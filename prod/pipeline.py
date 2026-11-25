"""Seed saved contract pairs once, then keep their WebSocket prices running."""

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from helpers.kafka import ensure_topics
from helpers.live_quotes import load_pairs
from helpers.section_catalog import resolve_section
from settings import BROKER, DATA_DIR, KAFKA_PARTITIONS, stage_settings

PROD = Path(__file__).resolve().parent


def worker_environment(section):
    """Use the same Python, Java and certificate setup for startup and refreshes."""
    env = os.environ.copy()
    env.pop("SPARK_HOME", None)
    env["PYTHONUNBUFFERED"] = "1"
    env["BD_SECTION"] = section
    if sys.platform == "darwin":
        env["JAVA_HOME"] = subprocess.check_output(
            ["/usr/libexec/java_home", "-v", "21"], text=True
        ).strip()
    if Path("/etc/ssl/cert.pem").exists():
        env.setdefault("SSL_CERT_FILE", "/etc/ssl/cert.pem")
        env.setdefault("REQUESTS_CA_BUNDLE", "/etc/ssl/cert.pem")
    return env


class PipelineJob:
    """One shared local job; repeated Start clicks do not create duplicate workers."""

    def __init__(self):
        self.process = None
        self.stopped = False
        self.section = None
        self.lock = threading.Lock()
        self.log_path = DATA_DIR / "pipeline.log"

    @property
    def running(self):
        return self.process is not None and self.process.poll() is None

    def start(self, section, resume=False):
        selected = resolve_section(section, DATA_DIR)
        section = selected["key"] if selected else "all"
        with self.lock:
            if self.running:
                return
            if not load_pairs(DATA_DIR, section):
                raise ValueError(
                    "Find contracts for this section before starting live updates"
                )
            self.stopped = False
            self.section = section
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            (DATA_DIR / "websocket_status.txt").unlink(missing_ok=True)
            environment = os.environ.copy()
            environment.pop("BD_RESUME_LIVE", None)
            if resume:
                environment["BD_RESUME_LIVE"] = "1"
            with self.log_path.open("w") as log:
                log.write(f"Starting {section} pipeline...\n")
                log.flush()
                self.process = subprocess.Popen(
                    [sys.executable, str(PROD / "pipeline.py"), section],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                    env=environment,
                )

    def stop(self):
        with self.lock:
            self.stopped = True
            if self.running:
                os.killpg(self.process.pid, signal.SIGTERM)
                try:
                    self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(self.process.pid, signal.SIGKILL)
                    self.process.wait()

    def status(self):
        """The web dashboard uses the same worker and log as a terminal run."""
        with self.lock:
            running = self.running
            code = self.process.poll() if self.process is not None else None
            if running:
                state = "running"
            elif self.stopped:
                state = "stopped"
            elif code:
                state = "failed"
            else:
                state = "idle"
            return {
                "enabled": True,
                "running": running,
                "state": state,
                "section": self.section,
                "exit_code": code,
                "log": self.recent_log(),
                "websockets": self.websocket_status(running),
            }

    def websocket_status(self, running):
        if not running:
            return "[WEB SOCKET CALL] Tracker is not running."
        path = DATA_DIR / "websocket_status.txt"
        try:
            text = path.read_text()
            age = time.time() - path.stat().st_mtime
        except FileNotFoundError:
            return "[WEB SOCKET CALL] Waiting for initial prices and WebSocket connections."
        if age > 30:
            return f"[WEB SOCKET CALL] Status is {age:.0f}s old; check the worker log.\n{text}"
        return text

    def recent_log(self):
        if not self.log_path.exists():
            return ""
        with self.log_path.open("rb") as log:
            log.seek(0, 2)
            log.seek(max(0, log.tell() - 8000))
            return log.read().decode("utf-8", errors="replace")


class DiscoveryJob(PipelineJob):
    """A bounded metadata job, separate from the long-running price workers."""

    def __init__(self):
        super().__init__()
        self.log_path = DATA_DIR / "discovery.log"

    def start(self, action, section):
        if action not in ("sections", "markets"):
            raise ValueError("Choose sections or markets")
        resolve_section(section, DATA_DIR)
        with self.lock:
            if self.running:
                return
            self.section = section
            self.stopped = False
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            with self.log_path.open("w") as log:
                environment = os.environ.copy()
                environment["PYTHONUNBUFFERED"] = "1"
                self.process = subprocess.Popen(
                    [sys.executable, str(PROD / "discover.py"), action, section],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                    env=environment,
                )

    def status(self):
        result = super().status()
        if result["state"] == "idle" and self.process is not None:
            result["state"] = "finished"
        result.pop("websockets", None)
        return result


def main():

    section = sys.argv[1] if len(sys.argv) == 2 else "sports"
    selected = resolve_section(section, DATA_DIR)
    section = selected["key"] if selected else "all"
    if not load_pairs(DATA_DIR, section):
        raise ValueError("Find contracts for this section before starting live updates")
    topics = [
        stage_settings(stage).output_topic
        for stage in ("events", "markets", "quotes", "tracker")
    ]
    ensure_topics(BROKER, topics, KAFKA_PARTITIONS)
    env = worker_environment(section)
    children = []

    def launch(filename, *arguments):
        print(f"Running {filename}", flush=True)
        child = subprocess.Popen(
            [sys.executable, str(PROD / filename), *arguments], env=env
        )
        children.append(child)
        return child

    def interrupted(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    try:
        archiver = launch("kafka.py")
        # Discovery is a separate action. Starting prices only reads its saved IDs.
        stages = [("quotes.py", [])]
        if os.environ.get("BD_RESUME_LIVE") == "1":
            print(
                "Resuming saved contract IDs; no discovery or REST price fetch.",
                flush=True,
            )
            stages = []
        for filename, arguments in stages:
            child = launch(filename, *arguments)
            while child.poll() is None:
                if archiver.poll() is not None:
                    raise RuntimeError("A live worker stopped; check the log")
                time.sleep(0.5)
            if child.returncode:
                raise RuntimeError(f"{filename} failed; check the log")
        # Discovery can add a different section while these workers stay alive.
        # The selected section limits initial REST seeding and the UI view;
        # live workers follow all saved IDs and new matched-markets messages.
        env["BD_SECTION"] = "all"
        tracker = launch("market_tracker.py")
        comparisons = launch("live_quotes.py")
        while True:
            if any(
                worker.poll() is not None for worker in (archiver, tracker, comparisons)
            ):
                raise RuntimeError("A live worker stopped; check the log")
            time.sleep(1)
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
        for child in children:
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Pipeline stopped.", flush=True)
