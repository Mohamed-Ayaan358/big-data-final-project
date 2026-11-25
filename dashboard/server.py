"""Serve the React dashboard using the prod pipeline and its saved Kafka updates."""

import argparse
import json
import logging
import math
import os
import re
import socket
import sys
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
# Reuse prod's processing code when this web server is run as a Python file.
sys.path.insert(0, str(REPO / "prod"))
from helpers.dashboard_data import archive_reader  # noqa: E402
from helpers.live_quotes import STREAM_HEALTH_SECONDS  # noqa: E402
from helpers.live_quotes import load_pairs  # noqa: E402
from helpers.market_links import saved_trade_links  # noqa: E402
from helpers.section_catalog import resolve_section, section_options  # noqa: E402
from pipeline import DiscoveryJob, PipelineJob  # noqa: E402
from settings import BROKER, stage_settings  # noqa: E402

WEB_DIST = REPO / "dashboard" / "web" / "dist"
DEFAULT_DATA_DIR = REPO / "prod" / "data"
ROW_CAP = 10000
LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
JSON_TYPE = "application/json; charset=utf-8"

# The CTA section streams one HLS video from Mux; those hosts are the only external origins allowed.
CSP = (
    "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self' data:; "
    "media-src 'self' blob: https://stream.mux.com; "
    "connect-src 'self' https://stream.mux.com https://*.mux.com; worker-src 'self' blob:; "
    "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)
SECURITY_HEADERS = {
    "Content-Security-Policy": CSP,
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Cache-Control": "no-store",
}
CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".woff2": "font/woff2",
    ".woff": "font/woff",
    ".png": "image/png",
    ".ico": "image/x-icon",
}
PAGE_PATHS = {"/", "/app"}  # Both serve the single-page app's index.html.
BUILD_HINT = (
    b"The web UI is not built. Run: cd dashboard/web && npm ci && npm run build\n"
    b"then reload. The /api endpoints work without it.\n"
)
STAGE_DIRS = {
    "events": "events/published",
    "matches": "markets/published",
    "quotes": "quotes/snapshots",
    "comparisons": "quotes/comparisons",
}
HEX_NAME = re.compile(r"^[0-9a-f]{32}$")
MAX_MATCH_DIRS = 200  # Matches come one dir per event per run; scan only the newest so old installs stay cheap.
FRESH_SECONDS = 120  # Snapshot age plus max fetch age.
LINK_DOMAINS = ("kalshi.com", "polymarket.com")
API_SOURCES = {
    "/api/events": "events",
    "/api/matches": "matches",
    "/api/quotes": "quotes",
    "/api/comparisons": "comparisons",
}
NO_DATA = {
    "available": False,
    "modified_at": None,
    "total": 0,
    "rows": [],
    "candidates": 0,
    "error": False,
}

# Live feed limits: tracker messages are untrusted, so every bound is enforced on ingest.
MAX_LIVE_BYTES = 64 * 1024
MAX_LIVE_CANDIDATES = 500
LIVE_POINTS = 500
MAX_CANDIDATE_CHARS = 200
BACKOFF_MAX_SECONDS = 60
# Same freshness limit as prod/quotes.py. The tracker sends only on change, so older legs are not trusted.
LIVE_MAX_AGE_SECONDS = 120
LIVE_FUTURE_TOLERANCE_SECONDS = (
    5  # Small clock skew allowed; a timestamp further ahead is stale.
)
MAX_ABS_NUMBER = 1e12  # Keeps every accepted number safe for timestamp arithmetic.
LIVE_DISABLED = "live feed not enabled"

log = logging.getLogger("dashboard")


class BadRequest(Exception):
    pass


def stage_dirs(data_dir, name):
    """Complete uuid output dirs of one stage, newest first, as (mtime, path). Lists one level only."""
    root = data_dir / STAGE_DIRS[name]
    try:
        entries = list(os.scandir(root))
        base = data_dir.resolve()
    except OSError:
        return []
    found = []
    for entry in entries:
        try:
            # Spark writes _SUCCESS last, so its presence means the dir is fully written.
            if (
                not HEX_NAME.match(entry.name)
                or entry.is_symlink()
                or not entry.is_dir(follow_symlinks=False)
                or not os.path.isfile(os.path.join(entry.path, "_SUCCESS"))
            ):
                continue
            path = Path(entry.path)
            if base not in path.resolve().parents:
                continue
            found.append((entry.stat().st_mtime, path))
        except OSError:
            continue
    found.sort(key=lambda item: (item[0], item[1].name), reverse=True)
    return found


def safe_url(value):
    """Untrusted trade link -> the same string when it is https on kalshi.com / polymarket.com, else None."""
    if (
        not isinstance(value, str)
        or len(value) > 2048
        or any(c.isspace() or c == "\\" or ord(c) < 32 for c in value)
    ):
        return None
    try:
        parts = urlsplit(value)
    except ValueError:
        return None
    host = parts.netloc.lower()
    if "@" in host or ":" in host:  # no userinfo, no port
        return None
    ok = parts.scheme == "https" and any(
        host == d or host.endswith("." + d) for d in LINK_DOMAINS
    )
    return value if ok else None


def clean(value):
    """Make a value JSON-safe: NaN/Inf -> None, datetimes -> ISO-8601 strings."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, Decimal):
        return clean(float(value))
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, datetime):
        return (
            value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        ).isoformat()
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


def iso(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat()


def load_table(path):
    # Choose scalar columns from the schema first, so nested columns (such as embeddings) are never loaded.
    schema = pa_dataset.dataset(path, format="parquet").schema
    columns = [field.name for field in schema if not pa.types.is_nested(field.type)]
    table = pq.read_table(path, columns=columns, coerce_int96_timestamp_unit="us")
    # Nanosecond values come back as pandas Timestamps; microseconds are plain datetimes.
    fields = [
        pa.field(f.name, pa.timestamp("us", f.type.tz))
        if pa.types.is_timestamp(f.type)
        else f
        for f in table.schema
    ]
    return table.cast(pa.schema(fields), safe=False)


def read_parquet(paths, limit, age=None, dedupe=None):
    """Rows of the dirs in `paths` (newest first). `dedupe` keeps the first row per value of that column."""
    tables = [load_table(path) for path in paths]
    table = (
        pa.concat_tables(tables, promote_options="permissive")
        if len(tables) > 1
        else tables[0]
    )
    if dedupe in table.column_names:
        seen, keep = set(), []
        for index, value in enumerate(table[dedupe].to_pylist()):
            if value not in seen:
                seen.add(value)
                keep.append(index)
        table = table.take(keep)
    candidates = 0
    if age is not None and "is_candidate" in table.column_names:
        ages = (
            table["max_fetch_age_seconds"].to_pylist()
            if "max_fetch_age_seconds" in table.column_names
            else [None] * table.num_rows
        )
        recent = (
            table["recent_snapshot"].to_pylist()
            if "recent_snapshot" in table.column_names
            else [True] * table.num_rows
        )
        streamed = (
            table["uses_websocket_health"].to_pylist()
            if "uses_websocket_health" in table.column_names
            else [False] * table.num_rows
        )
        health_ages = (
            table["max_health_age_seconds"].to_pylist()
            if "max_health_age_seconds" in table.column_names
            else [None] * table.num_rows
        )
        fresh = [
            r is not False and a is not None and 0 <= age + a <= expiry
            for r, a, expiry in zip(
                recent,
                [
                    h if stream else fetched
                    for stream, h, fetched in zip(streamed, health_ages, ages)
                ],
                [
                    STREAM_HEALTH_SECONDS if stream else FRESH_SECONDS
                    for stream in streamed
                ],
            )
        ]
        live = [
            c is True and f for c, f in zip(table["is_candidate"].to_pylist(), fresh)
        ]
        table = table.append_column("fresh", pa.array(fresh, pa.bool_()))
        table = table.append_column("live_candidate", pa.array(live, pa.bool_()))
        candidates = live.count(True)
    if "spread_after_buffer" in table.column_names:
        # Best spreads first, nulls last, so the row cap keeps the most useful rows.
        table = table.take(
            pc.array_sort_indices(table["spread_after_buffer"], order="descending")
        )
    return table.num_rows, table.slice(0, limit).to_pylist(), candidates


def snapshot(name, data_dir, limit, now=None):
    """One source as {available, modified_at, total, rows, candidates, error}; never raises."""
    now = time.time() if now is None else now
    result = dict(NO_DATA)
    try:
        catalog = Path(data_dir) / "matched_pairs.json"
        if name == "matches" and catalog.exists():
            # Discovery results exist before any price worker has run.
            pairs = list(load_pairs(data_dir).values())
            links = saved_trade_links(Path(data_dir))
            rows = []
            for pair in pairs[:limit]:
                row = dict(pair)
                saved = links.get(pair["match_id"], {})
                for key in ("kalshi_trade_url", "polymarket_trade_url"):
                    row[key] = safe_url(pair.get(key) or saved.get(key))
                rows.append(row)
            return {
                **NO_DATA,
                "available": True,
                "source": "pair-catalog",
                "modified_at": iso(catalog.stat().st_mtime),
                "total": len(pairs),
                "rows": rows,
            }
        if name in ("quotes", "comparisons"):
            kind = "quote" if name == "quotes" else "comparison"
            archived = archive_reader(Path(data_dir).resolve()).snapshot(
                kind, limit, now
            )
            if archived is not None:
                for row in archived["rows"]:
                    for key in ("kalshi_trade_url", "polymarket_trade_url"):
                        if key in row:
                            row[key] = safe_url(row[key])
                if name == "comparisons":
                    archived["checked_at"] = iso(now)
                return archived
        dirs = stage_dirs(data_dir, name)
        if name == "matches":
            dirs = dirs[:MAX_MATCH_DIRS]
        else:
            dirs = dirs[:1]
        if dirs:
            mtime = dirs[0][0]
            total, rows, candidates = read_parquet(
                [path for _, path in dirs],
                limit,
                age=max(0, now - mtime),
                dedupe="match_id" if name == "matches" else None,
            )
            if name == "comparisons":
                for row in rows:
                    for key in ("kalshi_trade_url", "polymarket_trade_url"):
                        if key in row:
                            row[key] = safe_url(row[key])
            result = {
                "available": True,
                "modified_at": iso(mtime),
                "total": total,
                "rows": rows,
                "candidates": candidates,
                "error": False,
            }
    except Exception:
        log.exception("could not read %s source", name)
        result = {**NO_DATA, "error": True}
    if name == "comparisons":
        result["checked_at"] = iso(now)
    return result


# Live feed: validation, spreads, and thread-safe state fed by one Kafka consumer thread


def is_number(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and (isinstance(value, int) or math.isfinite(value))
        and abs(value) < MAX_ABS_NUMBER
    )


def price_ok(value):
    return value is None or (is_number(value) and 0 <= value <= 1)


def venue_fields(raw):
    """One venue's whitelisted fields, or None when the shape is wrong."""
    if not isinstance(raw, dict):
        return None
    fields = {key: raw.get(key) for key in ("yes_buy", "no_buy", "ts")}
    if not (
        price_ok(fields["yes_buy"])
        and price_ok(fields["no_buy"])
        and (fields["ts"] is None or is_number(fields["ts"]))
    ):
        return None
    for key in (
        "yes_ts",
        "no_ts",
        "yes_size",
        "no_size",
        "yes_checked_at",
        "no_checked_at",
    ):
        if key in raw:
            value = raw[key]
            if value is not None and (not is_number(value) or value < 0):
                return None
            fields[key] = value
    for key in ("yes_stream_connected", "no_stream_connected"):
        if key in raw:
            if raw[key] is not None and not isinstance(raw[key], bool):
                return None
            fields[key] = raw[key]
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
    venues = {
        name: venue_fields(data.get(name, {})) for name in ("polymarket", "kalshi")
    }
    if (
        not isinstance(candidate, str)
        or not 1 <= len(candidate) <= MAX_CANDIDATE_CHARS
        or not (ts is None or is_number(ts))
        or any(v is None for v in venues.values())
    ):
        return None
    result = {"candidate": candidate, "ts": ts, **venues}
    if isinstance(data.get("match_id"), str):
        result["match_id"] = data["match_id"][:200]
        section = data.get("section")
        result["section"] = section[:100] if isinstance(section, str) else "unknown"
    match = data.get("match") if isinstance(data.get("match"), dict) else {}
    for key in (
        "kalshi_title",
        "polymarket_title",
        "kalshi_yes_label",
        "kalshi_contract_id",
        "polymarket_contract_id",
    ):
        value = data.get(key) or match.get(key)
        if isinstance(value, str):
            result[key] = value[:2000]
    for key in ("kalshi_trade_url", "polymarket_trade_url"):
        result[key] = safe_url(data.get(key) or match.get(key))
    return result


def pair_spread(a, b):
    return None if a is None or b is None else 1 - (a + b)


def live_row(record, now):
    poly, kalshi = record["polymarket"], record["kalshi"]
    if record.get("match_id"):
        return matched_live_row(record, now)
    # Each pair: (spread, venue timestamps of the two legs behind it).
    pairs = {
        "yes_poly_no_kalshi": (
            pair_spread(poly["yes_buy"], kalshi["no_buy"]),
            (poly["ts"], kalshi["ts"]),
        ),
        "yes_kalshi_no_poly": (
            pair_spread(kalshi["yes_buy"], poly["no_buy"]),
            (kalshi["ts"], poly["ts"]),
        ),
        "poly_internal": (
            pair_spread(poly["yes_buy"], poly["no_buy"]),
            (poly["ts"], poly["ts"]),
        ),
    }
    known = [name for name, (value, _) in pairs.items() if value is not None]
    best_name = max(known, key=lambda name: pairs[name][0], default=None)
    best, leg_ts = pairs[best_name] if best_name else (None, (None, None))
    # Oldest leg decides the age. An unknown timestamp counts as stale.
    age = None if any(ts is None for ts in leg_ts) else now - min(leg_ts)
    # A timestamp far in the future would give a negative age, so it counts as stale too.
    stale = (
        age is None or not -LIVE_FUTURE_TOLERANCE_SECONDS <= age <= LIVE_MAX_AGE_SECONDS
    )
    return {
        "candidate": record["candidate"],
        "ts": record["ts"],
        "polymarket": poly,
        "kalshi": kalshi,
        **{name: value for name, (value, _) in pairs.items()},
        "best_spread": best,
        "best_leg_age_seconds": age,
        "stale": stale,
        "is_candidate": best is not None and best > 0 and not stale,
    }


def matched_live_row(record, now):
    """A quiet book remains current while its socket confirms uninterrupted health."""
    poly, kalshi = record["polymarket"], record["kalshi"]
    directions = {}
    for name, yes, no in [
        ("yes_poly_no_kalshi", poly, kalshi),
        ("yes_kalshi_no_poly", kalshi, poly),
    ]:
        spread = pair_spread(yes["yes_buy"], no["no_buy"])
        streamed = any(
            v.get(key) is not None
            for v, key in ((yes, "yes_stream_connected"), (no, "no_stream_connected"))
        )
        times = (
            (yes.get("yes_checked_at"), no.get("no_checked_at"))
            if streamed
            else (yes.get("yes_ts"), no.get("no_ts"))
        )
        age = now - min(times) if all(t is not None for t in times) else None
        if streamed:
            fresh = (
                yes.get("yes_stream_connected") is True
                and no.get("no_stream_connected") is True
                and age is not None
                and 0 <= age <= STREAM_HEALTH_SECONDS
            )
        else:
            fresh = (
                age is not None
                and 0 <= age <= LIVE_MAX_AGE_SECONDS
                and abs(times[0] - times[1]) <= 30
            )
        sizes = (yes.get("yes_size"), no.get("no_size"))
        sized = all(s is not None and s > 0 for s in sizes)
        current = fresh and sized and spread is not None
        directions[name] = (spread, age, current)
    name = max(
        directions,
        key=lambda k: (
            directions[k][2],
            directions[k][0] if directions[k][0] is not None else -math.inf,
        ),
    )
    spread, age, current = directions[name]
    metadata = {
        key: record.get(key)
        for key in (
            "kalshi_title",
            "polymarket_title",
            "kalshi_yes_label",
            "kalshi_contract_id",
            "polymarket_contract_id",
            "kalshi_trade_url",
            "polymarket_trade_url",
        )
    }
    return {
        "candidate": record["candidate"],
        "match_id": record["match_id"],
        **metadata,
        "section": record.get("section", "unknown"),
        "ts": record["ts"],
        "polymarket": poly,
        "kalshi": kalshi,
        **{key: value[0] for key, value in directions.items()},
        "poly_internal": pair_spread(poly["yes_buy"], poly["no_buy"]),
        "best_spread": spread,
        "best_direction": name,
        "best_leg_age_seconds": age,
        "stale": not current,
        "is_candidate": spread is not None and spread > 0 and current,
    }


class LiveFeed:
    """Latest tracker state per candidate. ingest() takes untrusted bytes and never raises."""

    def __init__(self, topic, active_pairs_path=None):
        self.topic = topic
        self.started_at = time.time()
        self.active_pairs_path = (
            Path(active_pairs_path) if active_pairs_path is not None else None
        )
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
        if self.active_pairs_path is not None:
            if (
                not record.get("match_id")
                or record["ts"] is None
                or record["ts"] < self.started_at - 5
            ):
                return False
        # Full match IDs are stable across title/label changes and Kafka replays.
        if record.get("match_id"):
            record["candidate"] = record["match_id"]
        name, poly, kalshi = record["candidate"], record["polymarket"], record["kalshi"]
        point = {
            "ts": record["ts"],
            "poly_yes": poly["yes_buy"],
            "poly_no": poly["no_buy"],
            "kalshi_yes": kalshi["yes_buy"],
            "kalshi_no": kalshi["no_buy"],
        }
        with self.lock:
            if name not in self.latest:
                if len(self.latest) >= MAX_LIVE_CANDIDATES:
                    if not self.cap_logged:  # Warn once, not on every dropped message.
                        log.warning(
                            "live feed: %d candidate limit reached; ignoring new candidates",
                            MAX_LIVE_CANDIDATES,
                        )
                        self.cap_logged = True
                    return False
                self.points[name] = deque(maxlen=LIVE_POINTS)
            self.latest[name] = record
            self.points[name].append(point)
            self.last_message_at = datetime.now(timezone.utc)
        return True

    def reset(self):
        self.started_at = time.time()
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
        active = None
        if self.active_pairs_path is not None:
            try:
                active = set(json.loads(self.active_pairs_path.read_text()))
            except (OSError, ValueError):
                active = set()
        with self.lock:
            if active is not None:
                for name in list(self.latest):
                    if self.latest[name].get("match_id") not in active:
                        del self.latest[name]
                        self.points.pop(name, None)
            rows = [live_row(record, now) for record in self.latest.values()]
            last, connected, reason = self.last_message_at, self.connected, self.reason
            ever_connected = self.ever_connected
        rows.sort(
            key=lambda row: (
                row["stale"],
                row["best_spread"] is None,
                -(row["best_spread"] or 0),
            )
        )
        if reason is not None:
            state = "unavailable"
        elif connected:
            state = "connected"
        else:
            state = "disconnected" if ever_connected else "connecting"
        return {
            "available": reason is None,
            "reason": reason,
            "connected": connected,
            "topic": self.topic,
            "state": state,
            "last_message_at": last.isoformat() if last else None,
            "rows": rows,
            "error": state in ("unavailable", "disconnected"),
        }


def live_status(feed):
    if feed is None:
        return {
            "available": False,
            "reason": LIVE_DISABLED,
            "connected": False,
            "topic": None,
            "state": "disabled",
            "last_message_at": None,
            "rows": [],
            "error": False,
        }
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
            consumer = Consumer(
                {
                    "bootstrap.servers": broker,
                    "group.id": "dashboard-" + uuid.uuid4().hex,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                    # The pipeline creates this topic with the configured partitions.
                    "allow.auto.create.topics": False,
                }
            )
            consumer.subscribe([topic])
            consumer.list_topics(
                topic, timeout=5
            )  # Raises when the broker is unreachable.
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


def summary(data_dir, live):
    # shortcut: full parse per source (rows dropped), fine at this data size; use parquet metadata counts if it grows.
    snaps = {name: snapshot(name, data_dir, 0) for name in STAGE_DIRS}
    feed = live_status(live)
    return {
        "sources": {
            name: {
                "available": s["available"],
                "rows": s["total"],
                "modified_at": s["modified_at"],
                "error": s["error"],
            }
            for name, s in snaps.items()
        },
        "live": {
            "available": feed["available"],
            "state": feed["state"],
            "rows": len(feed["rows"]),
            "modified_at": feed["last_message_at"],
            "error": feed["error"],
        },
        "candidates": snaps["comparisons"]["candidates"],
        "errors": sum(s["error"] for s in snaps.values()),
    }


def build_static(dist):
    """URL path -> (file, content type) for every known file under dist.
    Requests only look names up in this dict, so a URL never builds a filesystem path."""
    files = {}
    root = Path(dist)
    if not root.is_dir():
        return files
    root = root.resolve()
    for path in root.rglob("*"):
        kind = CONTENT_TYPES.get(path.suffix.lower())
        if (
            kind
            and path.is_file()
            and not path.is_symlink()
            and root in path.resolve().parents
        ):
            files["/" + path.relative_to(root).as_posix()] = (path, kind)
    return files


def current_static_files(server):
    """Refresh the file whitelist when a frontend rebuild replaces index.html."""
    index = server.web_dir / "index.html"
    try:
        info = index.stat()
        signature = (info.st_mtime_ns, info.st_size, info.st_ino)
    except OSError:
        signature = None
    with server.static_lock:
        if signature != server.static_signature:
            server.static = build_static(server.web_dir)
            server.static_signature = signature
        return server.static


def static_reply(files, url_path):
    entry = files.get("/index.html" if url_path in PAGE_PATHS else url_path)
    if entry is None:
        if (
            url_path in PAGE_PATHS
        ):  # dist is missing or has no index.html: say how to build it.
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

    def do_POST(self):
        if urlsplit(self.path).path not in (
            "/api/pipeline/start",
            "/api/pipeline/stop",
            "/api/discovery/sections",
            "/api/discovery/markets",
        ):
            self.method_not_allowed()
            return
        self.reply(self.control_pipeline)

    def control_pipeline(self):
        # Browser controls must come from this dashboard, using JSON rather than a form.
        origin = self.headers.get("Origin")
        if origin is not None and origin != "http://" + self.headers.get("Host", ""):
            return json_reply(403, {"error": "origin not allowed"})
        if self.headers.get_content_type() != "application/json":
            return json_reply(415, {"error": "send application/json"})
        if self.headers.get("Transfer-Encoding"):
            raise BadRequest("chunked requests are not supported")
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 1 <= length <= 1024:
                raise ValueError
            body = json.loads(self.rfile.read(length))
            if not isinstance(body, dict):
                raise ValueError
        except (ValueError, RecursionError):
            raise BadRequest("send a JSON object of at most 1024 bytes")
        job = self.server.job
        if job is None:
            return json_reply(
                409,
                {"error": "pipeline controls require the default prod/data directory"},
            )
        path = urlsplit(self.path).path
        if path.startswith("/api/discovery/"):
            if self.server.discovery is None:
                return json_reply(409, {"error": "discovery controls are unavailable"})
            try:
                self.server.discovery.start(
                    path.rsplit("/", 1)[1], body.get("section", "all")
                )
            except ValueError as error:
                raise BadRequest(str(error))
            return json_reply(200, self.server.discovery.status())
        if path.endswith("/start"):
            section = body.get("section", "sports")
            try:
                resolve_section(section, self.server.data_dir)
            except ValueError as error:
                raise BadRequest(str(error))
            resume = body.get("resume", False)
            if not isinstance(resume, bool):
                raise BadRequest("resume must be true or false")
            try:
                if resume:
                    job.start(section, resume=True)
                else:
                    job.start(section)
            except ValueError as error:
                raise BadRequest(str(error))
        else:
            job.stop()
        return json_reply(200, job.status())

    def method_not_allowed(self):
        self.reply(
            lambda: json_reply(405, {"error": "method not allowed"}), allow="GET"
        )

    do_PUT = do_DELETE = do_PATCH = do_OPTIONS = do_HEAD = method_not_allowed

    def get(self):
        url = urlsplit(self.path)
        files = current_static_files(self.server)
        if url.path in PAGE_PATHS or url.path in files:
            return static_reply(files, url.path)
        if url.path == "/api/pipeline":
            job = self.server.job
            return json_reply(
                200,
                job.status()
                if job is not None
                else {
                    "enabled": False,
                    "running": False,
                    "state": "disabled",
                    "section": None,
                    "log": "",
                },
            )
        if url.path == "/api/sections":
            return json_reply(200, {"sections": section_options(self.server.data_dir)})
        if url.path == "/api/discovery":
            discovery = self.server.discovery
            return json_reply(
                200,
                discovery.status()
                if discovery
                else {
                    "enabled": False,
                    "running": False,
                    "state": "disabled",
                    "log": "",
                },
            )
        if url.path == "/api/summary":
            return json_reply(200, summary(self.server.data_dir, self.server.live))
        if url.path == "/api/live":
            return json_reply(200, live_status(self.server.live))
        if url.path == "/api/live/history":
            return json_reply(200, live_history(self.server.live, url.query))
        if url.path in API_SOURCES:
            return json_reply(
                200, snapshot(API_SOURCES[url.path], self.server.data_dir, ROW_CAP)
            )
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
                status, content_type, body = json_reply(
                    500, {"error": "internal error"}
                )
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
        # Even malformed request lines need an HTTP response with headers.
        if self.request_version == "HTTP/0.9":
            self.request_version = "HTTP/1.0"
        body = json_reply(code, {"error": responses.get(code, "error").lower()})
        self.respond(*body, close=True)

    def log_request(self, code="-", size="-"):
        # Log the path only: query strings and response data stay out of the log.
        log.info(
            "%s %s %s",
            getattr(self, "command", "-"),
            urlsplit(getattr(self, "path", "-")).path,
            code,
        )

    def log_message(self, format, *args):
        log.info(format, *args)


def make_server(host, port, data_dir, live=None, web_dir=WEB_DIST, job=None):
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    server_class = type(
        "DashboardServer", (ThreadingHTTPServer,), {"address_family": family}
    )
    server = server_class((host, port), Handler)
    server.data_dir = Path(data_dir)
    server.live = live
    server.job = job
    if job is None and Path(data_dir).resolve() == DEFAULT_DATA_DIR.resolve():
        server.job = PipelineJob()
    server.discovery = DiscoveryJob() if isinstance(server.job, PipelineJob) else None
    server.web_dir = Path(web_dir)
    server.static_lock = threading.Lock()
    server.static_signature = None
    server.static = build_static(server.web_dir)
    server.allowed_hosts = {
        f"{name}:{server.server_port}" for name in ("localhost", "127.0.0.1", "[::1]")
    }
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="React dashboard and controls for the prod pipeline."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument(
        "--kafka-broker",
        default=BROKER,
        help="Kafka bootstrap servers for the live feed",
    )
    parser.add_argument(
        "--live-topic",
        default=stage_settings("tracker").output_topic,
        help="Topic written by prod/market_tracker.py",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    if args.host not in LOOPBACK_HOSTS:
        log.warning(
            "Binding to %s exposes this dashboard beyond this machine. It has no login.",
            args.host,
        )
    live = None
    if args.kafka_broker and args.live_topic:
        active_pairs = (
            args.data_dir / "tracked_pairs.json"
            if args.live_topic == stage_settings("tracker").output_topic
            else None
        )
        live = LiveFeed(args.live_topic, active_pairs_path=active_pairs)
        threading.Thread(
            target=run_consumer,
            args=(live, args.kafka_broker, args.live_topic),
            daemon=True,
            name="live-feed",
        ).start()
        log.info("Live feed on topic %s", args.live_topic)
    server = make_server(args.host, args.port, args.data_dir, live)
    log.info(
        "Dashboard on http://localhost:%d (data: %s)", server.server_port, args.data_dir
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if server.discovery is not None:
            server.discovery.stop()
        if server.job is not None:
            server.job.stop()
        server.server_close()


if __name__ == "__main__":
    main()
