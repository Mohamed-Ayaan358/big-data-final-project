"""Read-only local dashboard over the files the pipeline writes, plus an optional live Kafka feed."""

import argparse
import json
import logging
import math
import socket
import threading
import time
import uuid
from collections import deque
from datetime import date, datetime, timezone
from decimal import Decimal
from http.client import responses
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pa_dataset
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parents[1]
WEB_DIST = Path(__file__).resolve().parent / "web" / "dist"
DEFAULT_DATA_DIR = REPO / "prod" / "data"
ROW_CAP = 10000
LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
JSON_TYPE = "application/json; charset=utf-8"

# The CTA section streams one HLS video from Mux; those hosts are the only external origins allowed.
CSP = ("default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self' data:; "
       "media-src 'self' blob: https://stream.mux.com; "
       "connect-src 'self' https://stream.mux.com https://*.mux.com; worker-src 'self' blob:; "
       "base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
SECURITY_HEADERS = {
    "Content-Security-Policy": CSP,
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Cache-Control": "no-store",
}
CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml", ".woff2": "font/woff2",
    ".woff": "font/woff", ".png": "image/png", ".ico": "image/x-icon",
}
PAGE_PATHS = {"/", "/app"}  # Both serve the single-page app's index.html.
BUILD_HINT = (b"The web UI is not built. Run: cd dashboard/web && npm ci && npm run build\n"
              b"then reload. The /api endpoints work without it.\n")
API_SOURCES = {"/api/events": "events", "/api/matches": "matches",
               "/api/quotes": "quotes", "/api/comparisons": "comparisons"}
NO_DATA = {"available": False, "modified_at": None, "total": 0, "rows": [], "candidates": 0, "error": False}

# Live feed limits: tracker messages are untrusted, so every bound is enforced on ingest.
MAX_LIVE_BYTES = 64 * 1024
MAX_LIVE_CANDIDATES = 500
LIVE_POINTS = 500
MAX_CANDIDATE_CHARS = 200
BACKOFF_MAX_SECONDS = 60
# Same freshness limit as prod/quotes.py. The tracker sends only on change, so older legs are not trusted.
LIVE_MAX_AGE_SECONDS = 120
LIVE_FUTURE_TOLERANCE_SECONDS = 5  # Small clock skew allowed; a timestamp further ahead is stale.
MAX_ABS_NUMBER = 1e12  # Keeps every accepted number safe for timestamp arithmetic.
LIVE_DISABLED = "live feed not enabled"

log = logging.getLogger("dashboard")


class BadRequest(Exception):
    pass


def source_paths(data_dir):
    latest = data_dir / "latest-quotes"
    return {
        "events": data_dir / "matched_events.parquet",
        "matches": data_dir / "matched_markets.parquet",
        "quotes": latest / "quotes.parquet",
        "comparisons": latest / "comparisons.parquet",
    }


def clean(value):
    """Make a value JSON-safe: NaN/Inf -> None, datetimes -> ISO-8601 strings."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, Decimal):
        return clean(float(value))
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: clean(item) for key, item in value.items()}
    if isinstance(value, list):
        return [clean(item) for item in value]
    return value


def json_reply(status, payload):
    body = json.dumps(clean(payload), allow_nan=False).encode("utf-8")
    return status, JSON_TYPE, body


def modified_at(path):
    stamps = [path.stat().st_mtime]
    if path.is_dir():
        stamps += [child.stat().st_mtime for child in path.iterdir()]
    return datetime.fromtimestamp(max(stamps), timezone.utc).isoformat()


def read_parquet(path, limit):
    # Choose scalar columns from the schema first, so nested columns (such as embeddings) are never loaded.
    schema = pa_dataset.dataset(path, format="parquet").schema
    columns = [field.name for field in schema if not pa.types.is_nested(field.type)]
    table = pq.read_table(path, columns=columns, coerce_int96_timestamp_unit="us")
    # Nanosecond values come back as pandas Timestamps; microseconds are plain datetimes.
    fields = [pa.field(f.name, pa.timestamp("us", f.type.tz)) if pa.types.is_timestamp(f.type) else f
              for f in table.schema]
    table = table.cast(pa.schema(fields), safe=False)
    if "spread_after_buffer" in table.column_names:
        # Best spreads first, nulls last, so the row cap keeps the most useful rows.
        spread = table["spread_after_buffer"]
        table = table.take(pc.array_sort_indices(spread, order="descending"))
    candidates = table["is_candidate"].to_pylist().count(True) if "is_candidate" in table.column_names else 0
    return table.num_rows, table.slice(0, limit).to_pylist(), candidates


def snapshot(name, paths, limit):
    """One source as {available, modified_at, total, rows, candidates, error}; never raises."""
    path = paths[name]
    if not path.exists():
        return dict(NO_DATA)
    try:
        total, rows, candidates = read_parquet(path, limit)
        return {"available": True, "modified_at": modified_at(path), "total": total,
                "rows": rows, "candidates": candidates, "error": False}
    except Exception:
        log.exception("could not read %s source", name)
        return {**NO_DATA, "error": True}


def count_source(name, path):
    """Cheap row count for /api/summary: parquet metadata only, no full parse."""
    if not path.exists():
        return dict(NO_DATA)
    try:
        dataset = pa_dataset.dataset(path, format="parquet")
        total = dataset.count_rows()
        candidates = 0
        if "is_candidate" in dataset.schema.names:
            column = dataset.to_table(columns=["is_candidate"]).column("is_candidate")
            candidates = column.to_pylist().count(True)
        return {"available": True, "modified_at": modified_at(path), "total": total,
                "rows": [], "candidates": candidates, "error": False}
    except Exception:
        log.exception("could not count %s source", name)
        return {**NO_DATA, "error": True}


# Live feed: validation, spreads, and thread-safe state fed by one Kafka consumer thread

def is_number(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and (isinstance(value, int) or math.isfinite(value)) and abs(value) < MAX_ABS_NUMBER)


def price_ok(value):
    return value is None or (is_number(value) and 0 <= value <= 1)


def venue_fields(raw):
    """One venue's whitelisted fields, or None when the shape is wrong."""
    if not isinstance(raw, dict):
        return None
    fields = {key: raw.get(key) for key in ("yes_buy", "no_buy", "ts")}
    if not (price_ok(fields["yes_buy"]) and price_ok(fields["no_buy"])
            and (fields["ts"] is None or is_number(fields["ts"]))):
        return None
    return fields


def validate_live(value):
    """Untrusted tracker message -> whitelisted record, or None. Never raises."""
    if not isinstance(value, (bytes, bytearray)) or len(value) > MAX_LIVE_BYTES:
        return None
    try:
        data = json.loads(value)
    except (ValueError, RecursionError):  # Deep nesting raises RecursionError.
        return None
    if not isinstance(data, dict):
        return None
    candidate, ts = data.get("candidate"), data.get("ts")
    venues = {name: venue_fields(data.get(name, {})) for name in ("polymarket", "kalshi")}
    if (not isinstance(candidate, str) or not 1 <= len(candidate) <= MAX_CANDIDATE_CHARS
            or not (ts is None or is_number(ts)) or any(v is None for v in venues.values())):
        return None
    return {"candidate": candidate, "ts": ts, **venues}


def pair_spread(a, b):
    return None if a is None or b is None else 1 - (a + b)


def live_row(record, now):
    poly, kalshi = record["polymarket"], record["kalshi"]
    # Each pair: (spread, venue timestamps of the two legs behind it).
    pairs = {
        "yes_poly_no_kalshi": (pair_spread(poly["yes_buy"], kalshi["no_buy"]), (poly["ts"], kalshi["ts"])),
        "yes_kalshi_no_poly": (pair_spread(kalshi["yes_buy"], poly["no_buy"]), (kalshi["ts"], poly["ts"])),
        "poly_internal": (pair_spread(poly["yes_buy"], poly["no_buy"]), (poly["ts"], poly["ts"])),
    }
    known = [name for name, (value, _) in pairs.items() if value is not None]
    best_name = max(known, key=lambda name: pairs[name][0], default=None)
    best, leg_ts = pairs[best_name] if best_name else (None, (None, None))
    # Oldest leg decides the age. An unknown timestamp counts as stale.
    age = None if any(ts is None for ts in leg_ts) else now - min(leg_ts)
    # A timestamp far in the future would give a negative age, so it counts as stale too.
    stale = age is None or not -LIVE_FUTURE_TOLERANCE_SECONDS <= age <= LIVE_MAX_AGE_SECONDS
    return {"candidate": record["candidate"], "ts": record["ts"], "polymarket": poly, "kalshi": kalshi,
            **{name: value for name, (value, _) in pairs.items()},
            "best_spread": best, "best_leg_age_seconds": age, "stale": stale,
            "is_candidate": best is not None and best > 0 and not stale}


class LiveFeed:
    """Latest tracker state per candidate. ingest() takes untrusted bytes and never raises."""

    def __init__(self, topic):
        self.topic = topic
        self.lock = threading.Lock()
        self.latest, self.points = {}, {}
        self.last_message_at = None
        self.connected = False
        self.ever_connected = False
        self.cap_logged = False
        self.reason = None  # Fixed string when the feed cannot run at all.

    def ingest(self, value):
        record = validate_live(value)
        if record is None:
            return False
        name, poly, kalshi = record["candidate"], record["polymarket"], record["kalshi"]
        point = {"ts": record["ts"], "poly_yes": poly["yes_buy"], "poly_no": poly["no_buy"],
                 "kalshi_yes": kalshi["yes_buy"], "kalshi_no": kalshi["no_buy"]}
        with self.lock:
            if name not in self.latest:
                if len(self.latest) >= MAX_LIVE_CANDIDATES:
                    if not self.cap_logged:  # Warn once, not on every dropped message.
                        log.warning("live feed: %d candidate limit reached; ignoring new candidates",
                                    MAX_LIVE_CANDIDATES)
                        self.cap_logged = True
                    return False
                self.points[name] = deque(maxlen=LIVE_POINTS)
            self.latest[name] = record
            self.points[name].append(point)
            self.last_message_at = datetime.now(timezone.utc)
        return True

    def reset(self):
        with self.lock:
            self.latest, self.points, self.last_message_at = {}, {}, None

    def set_connected(self, value):
        with self.lock:
            self.connected = value
            self.ever_connected = self.ever_connected or value

    def set_unavailable(self, reason):
        with self.lock:
            self.reason = reason

    def history(self, name):
        with self.lock:
            return list(self.points.get(name, ()))

    def status(self, now=None):
        now = time.time() if now is None else now
        with self.lock:
            rows = [live_row(record, now) for record in self.latest.values()]
            last, connected, reason = self.last_message_at, self.connected, self.reason
            ever_connected = self.ever_connected
        rows.sort(key=lambda row: (row["best_spread"] is None, -(row["best_spread"] or 0)))
        if reason is not None:
            state = "unavailable"
        elif connected:
            state = "connected"
        else:
            state = "disconnected" if ever_connected else "connecting"
        return {"available": reason is None, "reason": reason, "connected": connected, "topic": self.topic,
                "state": state, "last_message_at": last.isoformat() if last else None, "rows": rows,
                "error": state in ("unavailable", "disconnected")}


def live_status(feed):
    if feed is None:
        return {"available": False, "reason": LIVE_DISABLED, "connected": False, "topic": None,
                "state": "disabled", "last_message_at": None, "rows": [], "error": False}
    return feed.status()


def live_history(feed, query):
    name = parse_qs(query).get("candidate", [""])[0]
    if not 1 <= len(name) <= MAX_CANDIDATE_CHARS:
        raise BadRequest("candidate must be 1-200 characters")
    return {"rows": feed.history(name) if feed else []}


def run_consumer(feed, broker, topic):
    """Consumer thread body. Imports confluent_kafka here, so the dashboard runs without it."""
    try:
        from confluent_kafka import Consumer, KafkaError
    except ImportError:
        feed.set_unavailable("confluent-kafka not installed")
        return
    delay = 1
    while True:
        consumer = None
        try:
            consumer = Consumer({"bootstrap.servers": broker, "group.id": "dashboard-" + uuid.uuid4().hex,
                                 "auto.offset.reset": "earliest", "enable.auto.commit": False})
            consumer.subscribe([topic])
            consumer.list_topics(topic, timeout=5)  # Raises when the broker is unreachable.
            # Every connect replays the topic from the start, so clear the state first to avoid duplicates.
            feed.reset()
            feed.set_connected(True)
            delay = 1
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(msg.error().str())
                feed.ingest(msg.value())
        except Exception:
            log.exception("live feed error; reconnecting in %s s", delay)
            feed.set_connected(False)
            time.sleep(delay)
            delay = min(delay * 2, BACKOFF_MAX_SECONDS)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:  # A failed close must not end the thread.
                    log.debug("live consumer close failed", exc_info=True)


def summary(paths, live):
    snaps = {name: count_source(name, path) for name, path in paths.items()}
    feed = live_status(live)
    return {
        "sources": {name: {"available": s["available"], "rows": s["total"],
                           "modified_at": s["modified_at"], "error": s["error"]}
                    for name, s in snaps.items()},
        "live": {"available": feed["available"], "state": feed["state"], "rows": len(feed["rows"]),
                 "modified_at": feed["last_message_at"], "error": feed["error"]},
        "candidates": snaps["comparisons"]["candidates"],
        "errors": sum(s["error"] for s in snaps.values()),
    }


def build_static(dist):
    """URL path -> (file, content type) for every known file under dist, built once at startup.
    Requests only look names up in this dict, so a URL never builds a filesystem path."""
    files = {}
    root = Path(dist)
    if not root.is_dir():
        return files
    root = root.resolve()
    for path in root.rglob("*"):
        kind = CONTENT_TYPES.get(path.suffix.lower())
        if kind and path.is_file() and not path.is_symlink() and root in path.resolve().parents:
            files["/" + path.relative_to(root).as_posix()] = (path, kind)
    return files


def static_reply(files, url_path):
    entry = files.get("/index.html" if url_path in PAGE_PATHS else url_path)
    if entry is None:
        if url_path in PAGE_PATHS:  # dist is missing or has no index.html: say how to build it.
            return 503, "text/plain; charset=utf-8", BUILD_HINT
        return json_reply(404, {"error": "not found"})
    path, kind = entry
    try:
        return 200, kind, path.read_bytes()
    except OSError:
        return json_reply(404, {"error": "not found"})


class Handler(BaseHTTPRequestHandler):
    server_version = "dashboard"
    sys_version = ""

    def do_GET(self):
        self.reply(self.get)

    def method_not_allowed(self):
        self.reply(lambda: json_reply(405, {"error": "method not allowed"}), allow="GET")

    do_POST = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = do_HEAD = method_not_allowed

    def get(self):
        url = urlsplit(self.path)
        if url.path in PAGE_PATHS or url.path in self.server.static:
            return static_reply(self.server.static, url.path)
        if url.path == "/api/summary":
            return json_reply(200, summary(self.server.paths, self.server.live))
        if url.path == "/api/live":
            return json_reply(200, live_status(self.server.live))
        if url.path == "/api/live/history":
            return json_reply(200, live_history(self.server.live, url.query))
        if url.path in API_SOURCES:
            return json_reply(200, snapshot(API_SOURCES[url.path], self.server.paths, ROW_CAP))
        return json_reply(404, {"error": "not found"})

    def reply(self, handler, allow=None):
        # Host allowlist first: blocks DNS-rebinding requests before any routing.
        if (self.headers.get("Host") or "").lower() not in self.server.allowed_hosts:
            status, content_type, body = json_reply(400, {"error": "host not allowed"})
        else:
            try:
                status, content_type, body = handler()
            except BadRequest as error:
                status, content_type, body = json_reply(400, {"error": str(error)})
            except Exception:
                log.exception("request failed: %s", urlsplit(self.path).path)
                status, content_type, body = json_reply(500, {"error": "internal error"})
        self.respond(status, content_type, body, allow=allow)

    def respond(self, status, content_type, body, allow=None, close=False):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in SECURITY_HEADERS.items():
            self.send_header(name, value)
        if allow:
            self.send_header("Allow", allow)
        if close:
            self.close_connection = True
            self.send_header("Connection", "close")
        self.end_headers()
        if getattr(self, "command", None) != "HEAD":
            self.wfile.write(body)

    def send_error(self, code, message=None, explain=None):
        # Stdlib error pages echo the raw request line. Send the same generic JSON as the API instead.
        # Can run before the request line is parsed, so nothing here reads self.command or self.headers.
        body = json_reply(code, {"error": responses.get(code, "error").lower()})
        self.respond(*body, close=True)

    def log_request(self, code="-", size="-"):
        # Log the path only: query strings and response data stay out of the log.
        log.info("%s %s %s", getattr(self, "command", "-"), urlsplit(getattr(self, "path", "-")).path, code)

    def log_message(self, format, *args):
        log.info(format, *args)


def make_server(host, port, data_dir, live=None, web_dir=WEB_DIST):
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    server_class = type("DashboardServer", (ThreadingHTTPServer,), {"address_family": family})
    server = server_class((host, port), Handler)
    server.paths = source_paths(Path(data_dir))
    server.live = live
    server.static = build_static(web_dir)
    server.allowed_hosts = {f"{name}:{server.server_port}" for name in ("localhost", "127.0.0.1", "[::1]")}
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(description="Read-only dashboard over pipeline outputs.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--kafka-broker", default=None, help="Kafka bootstrap servers for the live feed")
    parser.add_argument("--live-topic", default=None, help="Topic written by streaming/websockets/market_tracker.py")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.host not in LOOPBACK_HOSTS:
        log.warning("Binding to %s exposes this dashboard beyond this machine. It has no login.", args.host)
    live = None
    if args.kafka_broker and args.live_topic:
        live = LiveFeed(args.live_topic)
        threading.Thread(target=run_consumer, args=(live, args.kafka_broker, args.live_topic),
                         daemon=True, name="live-feed").start()
        log.info("Live feed on topic %s", args.live_topic)
    server = make_server(args.host, args.port, args.data_dir, live)
    log.info("Dashboard on http://localhost:%d (data: %s)", server.server_port, args.data_dir)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
