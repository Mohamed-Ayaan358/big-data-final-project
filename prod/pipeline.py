"""Run the existing stages in order. Used by the dashboard Start button."""

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from helpers.kafka import ensure_topics
from settings import BROKER, DATA_DIR, KAFKA_PARTITIONS, stage_settings

PROD = Path(__file__).resolve().parent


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

    def start(self, section):
        if section not in ("sports", "politics", "all"):
            raise ValueError("Unknown section")
        with self.lock:
            if self.running:
                return
            self.stopped = False
            self.section = section
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            with self.log_path.open("w") as log:
                log.write(f"Starting {section} pipeline...\n")
                log.flush()
                self.process = subprocess.Popen(
                    [sys.executable, str(PROD / "pipeline.py"), section],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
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
            }

    def recent_log(self):
        if not self.log_path.exists():
            return ""
        with self.log_path.open("rb") as log:
            log.seek(0, 2)
            log.seek(max(0, log.tell() - 8000))
            return log.read().decode("utf-8", errors="replace")


def main():

    section = sys.argv[1] if len(sys.argv) == 2 else "sports"
    if section not in ("sports", "politics", "all"):
        raise ValueError("Choose sports, politics or all")
    topics = [
        stage_settings(stage).output_topic for stage in ("events", "markets", "quotes")
    ]
    ensure_topics(BROKER, topics, KAFKA_PARTITIONS)
    env = os.environ.copy()
    env.pop("SPARK_HOME", None)  # Use the JARs installed with this Python's PySpark.
    env["PYTHONUNBUFFERED"] = "1"
    if sys.platform == "darwin":
        env["JAVA_HOME"] = subprocess.check_output(
            ["/usr/libexec/java_home", "-v", "21"], text=True
        ).strip()
    if Path("/etc/ssl/cert.pem").exists():
        env.setdefault("SSL_CERT_FILE", "/etc/ssl/cert.pem")
        env.setdefault("REQUESTS_CA_BUNDLE", "/etc/ssl/cert.pem")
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
        quotes = launch("quotes.py")
        for filename, arguments in [("events.py", [section]), ("markets.py", [])]:
            child = launch(filename, *arguments)
            while child.poll() is None:
                if archiver.poll() is not None or quotes.poll() is not None:
                    raise RuntimeError("A live worker stopped; check the log")
                time.sleep(0.5)
            if child.returncode:
                raise RuntimeError(f"{filename} failed; check the log")
        while True:
            if archiver.poll() is not None or quotes.poll() is not None:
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
