"""Read-only local dashboard over the files the pipeline already writes."""

import argparse
import json
import logging
import math
import socket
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
STATIC_DIR = Path(__file__).resolve().parent / "static"
DEFAULT_DATA_DIR = REPO / "Cleanup" / "data"
EVENTS_FILE = REPO / "contract_matching" / "discovery" / "sections.json"
ROW_CAP = 10000
HISTORY_DEFAULT, HISTORY_MAX = 500, 5000
LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
JSON_TYPE = "application/json; charset=utf-8"

SECURITY_HEADERS = {
    "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; "
                               "img-src 'self' data:; connect-src 'self'; base-uri 'none'; "
                               "form-action 'none'; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Cache-Control": "no-store",
}
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/static/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/static/style.css": ("style.css", "text/css; charset=utf-8"),
}
API_SOURCES = {"/api/events": "events", "/api/matches": "matches",
               "/api/quotes": "quotes", "/api/comparisons": "comparisons"}
SCALARS = (str, int, float, bool)
NO_DATA = {"available": False, "modified_at": None, "total": 0, "rows": [], "candidates": 0, "error": False}

log = logging.getLogger("dashboard")


class BadRequest(Exception):
    pass


def source_paths(data_dir, events_file=EVENTS_FILE):
    latest = data_dir / "latest-quotes"
    return {
        "events": events_file,
        "matches": data_dir / "quote_matches.parquet",
        "quotes": latest / "quotes.parquet",
        "comparisons": latest / "comparisons.parquet",
        "history": data_dir / "kafka-quotes.jsonl",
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
    table = pq.read_table(path, coerce_int96_timestamp_unit="us")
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


def read_events(path, limit):
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("sections.json must be a JSON object")
    rows = [{"event_key": key, **value} for key, value in list(data.items())[:limit]
            if isinstance(value, dict)]
    return len(data), rows, 0


def read_history(path, limit):
    total, recent = 0, deque(maxlen=limit)
    with path.open(encoding="utf-8", errors="replace") as source:
        for line in source:
            try:
                record = json.loads(line)
            except (ValueError, RecursionError):  # Deep nesting raises RecursionError.
                continue  # Malformed lines are skipped, not fatal.
            # Scalars only: nested values could fail later in clean() or json.dumps.
            if isinstance(record, dict) and all(value is None or isinstance(value, SCALARS)
                                                for value in record.values()):
                total += 1
                recent.append(record)
    return total, list(recent), 0


def snapshot(name, paths, limit):
    """One source as {available, modified_at, total, rows, candidates, error}; never raises."""
    path = paths[name]
    if not path.exists():
        return dict(NO_DATA)
    try:
        if name == "events":
            total, rows, candidates = read_events(path, limit)
        elif name == "history":
            total, rows, candidates = read_history(path, limit)
        else:
            total, rows, candidates = read_parquet(path, limit)
        return {"available": True, "modified_at": modified_at(path), "total": total,
                "rows": rows, "candidates": candidates, "error": False}
    except Exception:
        log.exception("could not read %s source", name)
        return {**NO_DATA, "error": True}


def count_source(name, path):
    """Cheap row count for /api/summary: parquet metadata, line counts, no full parse."""
    if not path.exists():
        return dict(NO_DATA)
    try:
        if name == "history":
            # shortcut: counts non-blank lines without parsing JSON, so malformed lines are included; parse if an exact count is ever needed.
            with path.open(encoding="utf-8", errors="replace") as source:
                total, candidates = sum(1 for line in source if line.strip()), 0
        elif name == "events":
            total, _, candidates = read_events(path, 0)
        else:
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


def summary(paths):
    snaps = {name: count_source(name, path) for name, path in paths.items()}
    return {
        "sources": {name: {"available": s["available"], "rows": s["total"],
                           "modified_at": s["modified_at"], "error": s["error"]}
                    for name, s in snaps.items()},
        "candidates": snaps["comparisons"]["candidates"],
        "errors": sum(s["error"] for s in snaps.values()),
    }


def history_limit(query):
    raw = parse_qs(query).get("limit", [str(HISTORY_DEFAULT)])[0]
    try:
        limit = int(raw)
    except ValueError:
        raise BadRequest("limit must be an integer")
    return min(max(limit, 1), HISTORY_MAX)


def file_reply(name, content_type):
    path = STATIC_DIR / name  # Fixed name from STATIC_FILES; the URL never builds a path.
    if not path.is_file():
        return json_reply(404, {"error": "not found"})
    return 200, content_type, path.read_bytes()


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
        if url.path in STATIC_FILES:
            return file_reply(*STATIC_FILES[url.path])
        if url.path == "/api/summary":
            return json_reply(200, summary(self.server.paths))
        if url.path == "/api/history":
            return json_reply(200, snapshot("history", self.server.paths, history_limit(url.query)))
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


def make_server(host, port, data_dir, events_file=EVENTS_FILE):
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    server_class = type("DashboardServer", (ThreadingHTTPServer,), {"address_family": family})
    server = server_class((host, port), Handler)
    server.paths = source_paths(Path(data_dir), Path(events_file))
    server.allowed_hosts = {f"{name}:{server.server_port}" for name in ("localhost", "127.0.0.1", "[::1]")}
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(description="Read-only dashboard over pipeline outputs.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.host not in LOOPBACK_HOSTS:
        log.warning("Binding to %s exposes this dashboard beyond this machine. It has no login.", args.host)
    server = make_server(args.host, args.port, args.data_dir)
    log.info("Dashboard on http://localhost:%d (data: %s)", server.server_port, args.data_dir)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
