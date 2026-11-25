"""Checks for the dashboard API, Parquet readers and optional WebSocket preview. Run from the repo root:
python -m unittest dashboard/test_server.py -v
"""

import contextlib
import http.client
import json
import socket
import sys
import os
import tempfile
import threading
import time
import types
import uuid
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import server  # noqa: E402

UTC = timezone.utc
WEB_SRC = Path(__file__).resolve().parent / "web"
REPO = Path(__file__).resolve().parents[1]


def write_dataset(data_dir, stage, table, name=None, age=0, success=True):
    """Write one Spark-style output dir <stage>/<uuid hex>/ with a part file and _SUCCESS; age is seconds old."""
    path = Path(data_dir) / stage / (name or uuid.uuid4().hex)
    path.mkdir(parents=True)
    pq.write_table(table, path / "part-00000.parquet")
    if success:
        (path / "_SUCCESS").write_text("")
    stamp = time.time() - age
    os.utime(path, (stamp, stamp))
    return path


def comparison_table(**overrides):
    row = {"match_id": ["m1", "m1"], "section": ["sports", "sports"],
           "kalshi_trade_url": ["https://kalshi.com/markets/kx", "http://kalshi.com/x"],
           "polymarket_trade_url": ["https://polymarket.com/event/okc", "https://evil.com/x"],
           "kalshi_title": ["NBA OKC", "NBA OKC"], "kalshi_yes_label": ["OKC", "OKC"],
           "polymarket_title": ["OKC wins", "OKC wins"], "polymarket_yes_label": ["OKC", "OKC"],
           "cosine_similarity": [0.95, 0.95], "match_status": ["needs_review", "needs_review"],
           "buy_yes_exchange": ["kalshi", "polymarket"], "buy_no_exchange": ["polymarket", "kalshi"],
           "buy_yes_ask": [0.15, 0.16], "buy_no_ask": [0.84, float("nan")], "total_cost": [0.99, None],
           "gross_spread": [0.01, None], "spread_after_buffer": [0.01, None], "top_size": [5.0, None],
           "gross_profit_at_top_size": [0.05, None], "recent_snapshot": [True, False],
           "max_fetch_age_seconds": [3.0, 3.0], "fetch_gap_seconds": [1.0, 1.0],
           "is_candidate": [True, False], "quote_error": [None, None]}
    row.update(overrides)
    return pa.table(row)


def write_fixture(data_dir):
    write_dataset(data_dir, "events/published", pa.table({
        "kalshi_event_id": ["KXNBA-27", "KXPRES-28"], "kalshi_title": ["2027 NBA", "2028 president"],
        "polymarket_event_id": ["nba-2027", "pres-2028"], "polymarket_title": ["NBA 2027", "President 2028"],
        "cosine_similarity": [0.93, 0.61], "review_status": ["needs_review", "needs_review"],
        "embedding": [[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]],  # Must never reach the API.
    }))
    # Matches: one dir per event; m1 appears in both dirs (the newer wins), m2 only in the older.
    def matches(ids, title):
        n = len(ids)
        return pa.table({"match_id": ids, "kalshi_title": [title] * n, "polymarket_title": ["OKC wins"] * n,
                         "kalshi_yes_label": ["OKC"] * n, "polymarket_yes_label": ["OKC"] * n,
                         "kalshi_contract_id": ["KX-1"] * n, "polymarket_contract_id": ["0xabc"] * n,
                         "cosine_similarity": [0.95] * n, "status": ["needs_review"] * n})
    write_dataset(data_dir, "markets/published", matches(["m1", "m2"], "old"), age=60)
    write_dataset(data_dir, "markets/published", matches(["m1"], "new"), age=10)
    fetched = [datetime(2026, 11, 23, 10, 0, tzinfo=UTC), datetime(2026, 11, 23, 10, 1, tzinfo=UTC)]
    write_dataset(data_dir, "quotes/snapshots", pa.table({
        "exchange": ["kalshi", "polymarket"], "contract_id": ["KX-1", "0xabc"],
        "bid": [0.14, float("nan")], "ask": [0.15, 0.16], "bid_size": [10.0, None], "ask_size": [20.0, 5.0],
        "exchange_timestamp": pa.array([None, None], pa.timestamp("ns", tz="UTC")),
        "error": [None, "HTTPError: 500"],
        "fetched_at": pa.array(fetched, pa.timestamp("us", tz="UTC")),
    }))
    write_dataset(data_dir, "quotes/comparisons", comparison_table())


@contextlib.contextmanager
def running(data_dir, live=None, web_dir=None):
    srv = server.make_server("127.0.0.1", 0, data_dir, live, web_dir or Path(data_dir) / "no-dist")
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        yield srv
    finally:
        srv.shutdown()
        srv.server_close()


def http_get(port, path, host=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request("GET", path, headers={"Host": f"127.0.0.1:{port}" if host is None else host})
    response = conn.getresponse()
    body = response.read()
    conn.close()
    return response.status, response.headers, body


def tracker_message(candidate, poly_yes=None, poly_no=None, kalshi_yes=None, kalshi_no=None, ts=1767000000.0):
    def venue(yes, no):
        return {"yes_buy": yes, "no_buy": no, "ts": ts}
    return json.dumps({"candidate": candidate, "partition": 0, "ts": ts, "source": "polymarket",
                       "polymarket": venue(poly_yes, poly_no), "kalshi": venue(kalshi_yes, kalshi_no)}).encode()


class DashboardTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        cls.data = cls.root / "data"
        write_fixture(cls.data)
        cls.dist = cls.root / "dist"
        (cls.dist / "assets").mkdir(parents=True)
        (cls.dist / "index.html").write_text("<!doctype html><title>Spreadboard</title>", encoding="utf-8")
        (cls.dist / "assets" / "app-abc.js").write_text("console.log(1)", encoding="utf-8")
        (cls.dist / "assets" / "app-abc.css").write_text("body{}", encoding="utf-8")
        (cls.dist / "assets" / "font.woff2").write_bytes(b"wOF2")
        (cls.dist / "assets" / "app.js.map").write_text("{}", encoding="utf-8")  # Unknown type: never served.
        (cls.root / "secret.txt").write_text("top secret", encoding="utf-8")
        cls.ctx = running(cls.data, web_dir=cls.dist)
        cls.srv = cls.ctx.__enter__()
        cls.port = cls.srv.server_port

    @classmethod
    def tearDownClass(cls):
        cls.ctx.__exit__(None, None, None)
        cls.tmp.cleanup()

    def get(self, path, host=None, method="GET", port=None):
        conn = http.client.HTTPConnection("127.0.0.1", port or self.port, timeout=5)
        default = f"127.0.0.1:{port or self.port}"
        conn.request(method, path, headers={"Host": default if host is None else host})
        response = conn.getresponse()
        body = response.read()
        conn.close()
        return response.status, response.headers, body

    def get_json(self, path, **kwargs):
        status, headers, body = self.get(path, **kwargs)
        return status, json.loads(body, parse_constant=self.fail_constant)

    def fail_constant(self, name):
        raise AssertionError(f"non-standard JSON constant {name} in response")

    # Security

    def test_security_headers_on_every_response(self):
        for path in ("/", "/app", "/assets/app-abc.js", "/api/summary", "/nope"):
            _, headers, _ = self.get(path)
            self.assertEqual(headers["Content-Security-Policy"], server.SECURITY_HEADERS["Content-Security-Policy"])
            self.assertIn("default-src 'none'", headers["Content-Security-Policy"])
            self.assertEqual(headers["X-Content-Type-Options"], "nosniff")
            self.assertEqual(headers["Referrer-Policy"], "no-referrer")
            self.assertEqual(headers["X-Frame-Options"], "DENY")
            self.assertEqual(headers["Cross-Origin-Resource-Policy"], "same-origin")
            self.assertEqual(headers["Cache-Control"], "no-store")

    def raw(self, payload):
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as sock:
            sock.sendall(payload)
            chunks = []
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
        return b"".join(chunks)

    def test_garbage_request_gets_generic_error_page(self):
        response = self.raw(b"GARBAGE <script>\r\n\r\n")
        self.assertIn(b"Content-Security-Policy", response)
        self.assertIn(b"Connection: close", response)
        self.assertNotIn(b"<script>", response)
        self.assertNotIn(b"GARBAGE", response)

    def test_unsupported_method_gets_generic_501(self):
        response = self.raw(f"FOO /api/summary HTTP/1.1\r\nHost: 127.0.0.1:{self.port}\r\n\r\n".encode())
        self.assertTrue(response.startswith(b"HTTP/1.0 501") or response.startswith(b"HTTP/1.1 501"), response[:40])
        self.assertIn(b"Content-Security-Policy", response)
        self.assertNotIn(b"Unsupported", response)
        self.assertNotIn(b"FOO", response)

    def test_no_cors_and_no_python_version_in_server_header(self):
        _, headers, _ = self.get("/api/summary")
        self.assertIsNone(headers.get("Access-Control-Allow-Origin"))
        self.assertNotIn("Python", headers.get("Server", ""))

    def test_content_types_have_charset(self):
        self.assertEqual(self.get("/")[1]["Content-Type"], "text/html; charset=utf-8")
        self.assertEqual(self.get("/assets/app-abc.css")[1]["Content-Type"], "text/css; charset=utf-8")
        self.assertEqual(self.get("/assets/app-abc.js")[1]["Content-Type"], "text/javascript; charset=utf-8")
        self.assertEqual(self.get("/assets/font.woff2")[1]["Content-Type"], "font/woff2")
        self.assertEqual(self.get("/api/summary")[1]["Content-Type"], "application/json; charset=utf-8")

    def test_host_header_allowlist(self):
        for host in ("evil.example:%d" % self.port, "localhost", f"127.0.0.1:{self.port + 1}", ""):
            status, _, _ = self.get("/api/summary", host=host)
            self.assertEqual(status, 400, host)
        for host in (f"localhost:{self.port}", f"127.0.0.1:{self.port}", f"[::1]:{self.port}"):
            status, _, _ = self.get("/api/summary", host=host)
            self.assertEqual(status, 200, host)

    def test_non_get_methods_are_405(self):
        for method in ("POST", "PUT", "DELETE", "OPTIONS"):
            status, headers, _ = self.get("/api/summary", method=method)
            self.assertEqual(status, 405, method)
            self.assertEqual(headers["Allow"], "GET")

    def test_static_whitelist_blocks_traversal(self):
        for path in ("/assets/../../secret.txt", "/assets/%2e%2e/%2e%2e/secret.txt", "/assets/..%2f..%2fsecret.txt",
                     "/static/../server.py", "/../server.py", "/secret.txt", "/assets/", "/assets/app.js.map",
                     "/app/", "/app/../server.py", "/static/app.js", "/assets/app-abc.js/../../../server.py"):
            status, _, body = self.get(path)
            self.assertEqual(status, 404, path)
            self.assertNotIn(b"def ", body)
            self.assertNotIn(b"top secret", body)

    def test_csp_has_exact_directives(self):
        csp = self.get("/")[1]["Content-Security-Policy"]
        for directive in ("default-src 'none'", "script-src 'self'", "style-src 'self'", "font-src 'self'",
                          "img-src 'self' data:", "media-src 'self' blob: https://stream.mux.com",
                          "connect-src 'self' https://stream.mux.com https://*.mux.com",
                          "worker-src 'self' blob:", "base-uri 'none'", "form-action 'none'", "frame-ancestors 'none'"):
            self.assertIn(directive, csp.split("; "))
        self.assertNotIn("unsafe", csp)

    def test_missing_dist_says_how_to_build(self):
        with tempfile.TemporaryDirectory() as tmp, running(Path(tmp)) as srv:
            for path in ("/", "/app"):
                status, headers, body = http_get(srv.server_port, path)
                self.assertEqual(status, 503)
                self.assertIn(b"npm run build", body)
                self.assertEqual(headers["Content-Type"], "text/plain; charset=utf-8")
            self.assertEqual(http_get(srv.server_port, "/api/summary")[0], 200)

    def test_built_frontend_has_no_html_sinks_or_inline_code(self):
        # Checks the real build when present; the sources always.
        for src in (WEB_SRC / "src").rglob("*.ts*"):
            text = src.read_text(encoding="utf-8")
            for sink in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "dangerouslySetInnerHTML"):
                self.assertNotIn(sink, text, src.name)
        index = WEB_SRC / "dist" / "index.html"
        if index.exists():
            html = index.read_text(encoding="utf-8")
            self.assertNotIn("<style", html)
            self.assertNotIn("style=", html)
            self.assertNotRegex(html, r"\son[a-z]+=")
            self.assertNotRegex(html, r"<script(?![^>]*\ssrc=)")
            self.assertNotIn("https://", html)

    def test_errors_do_not_leak_paths(self):
        status, _, body = self.get("/api/live/history")
        self.assertEqual(status, 400)
        self.assertNotIn(str(self.root).encode(), body)
        self.assertNotIn(b"Traceback", body)

    # Routing

    def test_index_and_static_files_served(self):
        for path in ("/", "/app"):
            status, _, body = self.get(path)
            self.assertEqual(status, 200)
            self.assertIn(b"Spreadboard", body)
        self.assertEqual(self.get("/assets/app-abc.js")[0], 200)
        self.assertEqual(self.get("/assets/app-abc.css")[0], 200)

    def test_rebuilt_assets_are_served_without_restarting(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            assets = root / "web" / "assets"
            assets.mkdir(parents=True)
            index = root / "web" / "index.html"
            index.write_text('<script src="/assets/old.js"></script>')
            (assets / "old.js").write_text("old build")
            with running(root / "data", web_dir=root / "web") as srv:
                self.assertEqual(http_get(srv.server_port, "/assets/old.js")[0], 200)
                (assets / "old.js").unlink()
                (assets / "new-build.js").write_text("new build")
                index.write_text('<script src="/assets/new-build.js"></script>')
                self.assertIn(b"new-build.js", http_get(srv.server_port, "/app")[2])
                status, _, body = http_get(srv.server_port, "/assets/new-build.js")
                self.assertEqual((status, body), (200, b"new build"))
                self.assertEqual(http_get(srv.server_port, "/assets/old.js")[0], 404)

    def test_frontend_can_be_built_after_server_starts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dist = root / "web"
            with running(root / "data", web_dir=dist) as srv:
                self.assertEqual(http_get(srv.server_port, "/app")[0], 503)
                (dist / "assets").mkdir(parents=True)
                (dist / "index.html").write_text('<script src="/assets/app.js"></script>')
                (dist / "assets" / "app.js").write_text("first build")
                self.assertEqual(http_get(srv.server_port, "/app")[0], 200)
                self.assertEqual(http_get(srv.server_port, "/assets/app.js")[0], 200)

    def test_unknown_path_is_json_404(self):
        status, body = self.get_json("/api/nothing")
        self.assertEqual(status, 404)
        self.assertIn("error", body)

    def test_old_history_endpoint_is_gone(self):
        status, body = self.get_json("/api/history?limit=5")
        self.assertEqual(status, 404)
        self.assertIn("error", body)

    def test_default_data_dir_is_prod_data(self):
        self.assertEqual(server.DEFAULT_DATA_DIR, REPO / "prod" / "data")

    # Data

    def test_summary_counts_and_candidates(self):
        status, body = self.get_json("/api/summary")
        self.assertEqual(status, 200)
        sources = body["sources"]
        self.assertEqual(sources["events"]["rows"], 2)
        self.assertEqual(sources["matches"]["rows"], 2)
        self.assertEqual(sources["quotes"]["rows"], 2)
        self.assertEqual(sources["comparisons"]["rows"], 2)
        self.assertNotIn("history", sources)
        for name, info in sources.items():
            self.assertTrue(info["available"], name)
            self.assertTrue(info["modified_at"].endswith("+00:00"), name)
        self.assertEqual(body["candidates"], 1)
        self.assertEqual(body["errors"], 0)
        self.assertFalse(body["live"]["available"])  # Live feed is off in this fixture.

    def test_events_from_matched_events_without_embeddings(self):
        status, body = self.get_json("/api/events")
        self.assertEqual(status, 200)
        self.assertTrue(body["available"])
        self.assertEqual(body["total"], 2)
        self.assertEqual({row["kalshi_event_id"] for row in body["rows"]}, {"KXNBA-27", "KXPRES-28"})
        for row in body["rows"]:
            self.assertNotIn("embedding", row)

    def test_matches_read_from_spark_directory(self):
        status, body = self.get_json("/api/matches")
        self.assertEqual(status, 200)
        self.assertEqual(body["total"], 2)
        rows = {row["match_id"]: row for row in body["rows"]}
        self.assertEqual(set(rows), {"m1", "m2"})
        self.assertEqual(rows["m1"]["kalshi_title"], "new")  # Newest dir wins the overlap.
        self.assertEqual(rows["m2"]["kalshi_title"], "old")
        self.assertIn("cosine_similarity", rows["m1"])

    def test_quotes_nan_to_null_and_timestamps_iso(self):
        status, body = self.get_json("/api/quotes")
        self.assertEqual(status, 200)
        kalshi, polymarket = body["rows"]
        self.assertIsNone(polymarket["bid"])  # NaN became null
        self.assertEqual(polymarket["error"], "HTTPError: 500")
        self.assertIsNone(kalshi["error"])
        self.assertEqual(kalshi["fetched_at"], "2026-11-23T10:00:00+00:00")
        self.assertIsNone(kalshi["exchange_timestamp"])

    def test_comparisons_rows(self):
        _, body = self.get_json("/api/comparisons")
        self.assertEqual(body["rows"][0]["is_candidate"], True)
        self.assertEqual(body["rows"][0]["live_candidate"], True)
        self.assertEqual(body["rows"][0]["section"], "sports")
        self.assertIsNone(body["rows"][1]["buy_no_ask"])
        self.assertFalse(body["rows"][1]["live_candidate"])
        self.assertTrue(body["checked_at"].endswith("+00:00"))

    def test_live_disabled_reports_unavailable(self):
        status, body = self.get_json("/api/live")
        self.assertEqual(status, 200)
        self.assertFalse(body["available"])
        self.assertFalse(body["connected"])
        self.assertEqual(body["state"], "disabled")
        self.assertEqual(body["rows"], [])
        self.assertIsNone(body["topic"])


class MissingAndBrokenDataTest(unittest.TestCase):
    def test_empty_data_dir_is_not_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            with running(Path(tmp) / "empty") as srv:
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                for path in ("/api/summary", "/api/events", "/api/matches", "/api/quotes",
                             "/api/comparisons", "/api/live"):
                    conn.request("GET", path, headers={"Host": f"localhost:{srv.server_port}"})
                    response = conn.getresponse()
                    body = json.loads(response.read())
                    self.assertEqual(response.status, 200, path)
                    if path == "/api/summary":
                        self.assertEqual(body["errors"], 0)
                        self.assertEqual(body["candidates"], 0)
                        self.assertFalse(body["live"]["available"])
                    else:
                        self.assertFalse(body["available"], path)
                        self.assertEqual(body["rows"], [], path)
                conn.close()

    def test_corrupt_file_reports_error_without_details(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad = root / "quotes" / "snapshots" / uuid.uuid4().hex
            bad.mkdir(parents=True)
            (bad / "_SUCCESS").write_text("")
            (bad / "part-0.parquet").write_bytes(b"not parquet")
            with running(root) as srv:
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                conn.request("GET", "/api/quotes", headers={"Host": f"127.0.0.1:{srv.server_port}"})
                response = conn.getresponse()
                raw = response.read()
                conn.request("GET", "/api/summary", headers={"Host": f"127.0.0.1:{srv.server_port}"})
                summary_body = json.loads(conn.getresponse().read())
                conn.close()
                self.assertEqual(response.status, 200)
                body = json.loads(raw)
                self.assertTrue(body["error"])
                self.assertFalse(body["available"])
                self.assertNotIn(tmp.encode(), raw)
                self.assertEqual(summary_body["errors"], 1)

    def test_embedding_only_file_drops_nested_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_dataset(root, "events/published", pa.table({"n": [1], "embedding": [[0.5, 0.25]], "meta": [{"a": 1}]}))
            with running(root) as srv:
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                conn.request("GET", "/api/events", headers={"Host": f"localhost:{srv.server_port}"})
                body = json.loads(conn.getresponse().read())
                conn.close()
                self.assertEqual(body["rows"], [{"n": 1}])

    def test_row_cap_keeps_best_spreads(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            spreads = [0.01, 0.09, None, 0.05, 0.02, 0.07]
            write_dataset(root, "quotes/comparisons", pa.table({"spread_after_buffer": spreads, "n": list(range(len(spreads)))}))
            with running(root) as srv, mock.patch.object(server, "ROW_CAP", 3):
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                conn.request("GET", "/api/comparisons", headers={"Host": f"localhost:{srv.server_port}"})
                body = json.loads(conn.getresponse().read())
                conn.close()
                self.assertEqual(body["total"], 6)
                self.assertEqual([row["spread_after_buffer"] for row in body["rows"]], [0.09, 0.07, 0.05])

    def test_row_cap_at_10000(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            count = 10001
            write_dataset(root, "quotes/comparisons", pa.table({"is_candidate": [True] * count, "n": list(range(count))}))
            with running(root) as srv:
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                conn.request("GET", "/api/comparisons", headers={"Host": f"localhost:{srv.server_port}"})
                body = json.loads(conn.getresponse().read())
                conn.close()
                self.assertEqual(body["total"], 10001)
                self.assertEqual(len(body["rows"]), 10000)


class SourceResolutionTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def comparisons(self, **kwargs):
        return server.snapshot("comparisons", self.root, 100, **kwargs)

    def test_discovered_pairs_visible_before_any_quotes_or_tracker(self):
        # Metadata fixture only; no prices or live Kafka messages are created.
        pair = dict(match_id="unit-new", section="politics", kalshi_title="Unit question?",
                    polymarket_title="Unit question?", kalshi_contract_id="unit-k",
                    polymarket_contract_id="unit-p", cosine_similarity=0.99)
        (self.root / "matched_pairs.json").write_text(json.dumps({pair["match_id"]: pair}))
        result = server.snapshot("matches", self.root, 100)
        self.assertTrue(result["available"])
        self.assertEqual(result["source"], "pair-catalog")
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["rows"][0]["kalshi_title"], "Unit question?")
        self.assertEqual(result["rows"][0]["section"], "politics")
        self.assertFalse(self.comparisons()["available"])
        self.assertFalse((self.root / "tracked_pairs.json").exists())

    def test_empty_catalog_does_not_restore_old_parquet_matches(self):
        write_fixture(self.root)
        (self.root / "matched_pairs.json").write_text("{}")
        result = server.snapshot("matches", self.root, 100)
        self.assertTrue(result["available"])
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["rows"], [])

    def test_catalog_respects_limit_and_validates_links_without_quote_rows(self):
        pair = dict(match_id="unit-new", kalshi_title="Unit", polymarket_title="Unit",
                    kalshi_trade_url="javascript:alert(1)", polymarket_trade_url="https://polymarket.com/event/unit")
        (self.root / "matched_pairs.json").write_text(json.dumps({pair["match_id"]: pair}))
        limited = server.snapshot("matches", self.root, 0)
        self.assertEqual(limited["total"], 1)
        self.assertEqual(limited["rows"], [])
        result = server.snapshot("matches", self.root, 100)
        self.assertIsNone(result["rows"][0]["kalshi_trade_url"])
        self.assertEqual(result["rows"][0]["polymarket_trade_url"], pair["polymarket_trade_url"])

    def test_newest_complete_dir_wins_and_incomplete_is_ignored(self):
        write_dataset(self.root, "quotes/comparisons", comparison_table(match_id=["old", "old"]), age=60)
        write_dataset(self.root, "quotes/comparisons", comparison_table(match_id=["new", "new"]), age=10)
        write_dataset(self.root, "quotes/comparisons", comparison_table(match_id=["half", "half"]), age=1, success=False)
        self.assertEqual({r["match_id"] for r in self.comparisons()["rows"]}, {"new"})

    def test_non_hex_name_and_symlink_are_ignored(self):
        write_dataset(self.root, "quotes/comparisons", comparison_table(match_id=["real", "real"]), age=60)
        write_dataset(self.root, "quotes/comparisons", comparison_table(match_id=["odd", "odd"]), name="not-a-uuid")
        write_dataset(self.root, "quotes/comparisons", comparison_table(match_id=["upper", "upper"]), name="A" * 32)
        outside = write_dataset(self.root / "elsewhere", "x", comparison_table(match_id=["out", "out"]))
        link = self.root / "quotes" / "comparisons" / ("b" * 32)
        try:
            link.symlink_to(outside, target_is_directory=True)
        except OSError:
            self.skipTest("symlinks not permitted here")
        self.assertEqual({r["match_id"] for r in self.comparisons()["rows"]}, {"real"})

    def test_matches_dedupe_across_dirs_keeping_newest(self):
        def table(ids, label):
            return pa.table({"match_id": ids, "kalshi_title": [label] * len(ids)})
        write_dataset(self.root, "markets/published", table(["a", "b"], "old"), age=50)
        write_dataset(self.root, "markets/published", table(["b", "c"], "new"), age=5)
        write_dataset(self.root, "markets/published", table(["z"], "half"), age=1, success=False)
        result = server.snapshot("matches", self.root, 100)
        self.assertEqual({r["match_id"]: r["kalshi_title"] for r in result["rows"]},
                         {"a": "old", "b": "new", "c": "new"})
        self.assertEqual(result["total"], 3)

    def test_missing_or_empty_stage_is_no_data(self):
        (self.root / "quotes" / "comparisons").mkdir(parents=True)
        for name in ("events", "matches", "quotes", "comparisons"):
            result = server.snapshot(name, self.root, 100)
            self.assertFalse(result["available"], name)
            self.assertFalse(result["error"], name)
            self.assertEqual(result["rows"], [], name)

    def test_modified_at_is_chosen_dir_mtime(self):
        path = write_dataset(self.root, "quotes/comparisons", comparison_table(), age=30)
        self.assertEqual(self.comparisons()["modified_at"], server.iso(path.stat().st_mtime))

    def test_live_candidate_depends_on_dir_age_and_fetch_age(self):
        # is_candidate [True, False]; max_fetch_age 3 s. Fresh dir: first row is live.
        write_dataset(self.root, "quotes/comparisons", comparison_table(), age=10)
        self.assertEqual([r["live_candidate"] for r in self.comparisons()["rows"]], [True, False])
        self.assertEqual(self.comparisons()["candidates"], 1)
        # Dir is 10 s old now: 100 s later 110 + 3 <= 120 (live); 108 s later 118 + 3 > 120 (not live).
        edge = self.comparisons(now=time.time() + 100)
        self.assertEqual(edge["candidates"], 1)
        late = self.comparisons(now=time.time() + 108)
        self.assertEqual([r["live_candidate"] for r in late["rows"]], [False, False])
        self.assertEqual(late["candidates"], 0)

    def test_old_fetch_age_is_not_live(self):
        write_dataset(self.root, "quotes/comparisons", comparison_table(max_fetch_age_seconds=[200.0, None]), age=1)
        rows = self.comparisons()["rows"]
        self.assertEqual([r["live_candidate"] for r in rows], [False, False])
        self.assertEqual([r["fresh"] for r in rows], [False, False])  # old data is stale even with no spread

    def test_trade_url_filter(self):
        good = ["https://kalshi.com/markets/x", "https://www.kalshi.com/m", "https://polymarket.com/event/a",
                "https://sub.polymarket.com/e"]
        bad = ["http://kalshi.com/x", "javascript:alert(1)", "https://evil.com/kalshi.com", "https://kalshi.com.evil.com/x",
               "https://user@kalshi.com/x", "https://user:pw@kalshi.com/x", "https://kalshi.com:8443/x",
               "https://notkalshi.com/x", "//kalshi.com/x", "https://kalshi.com/x y", "https://kalshi.com\\@evil.com/",
               "", None, 5]
        for url in good:
            self.assertEqual(server.safe_url(url), url, url)
        for url in bad:
            self.assertIsNone(server.safe_url(url), url)
        write_dataset(self.root, "quotes/comparisons", comparison_table())
        rows = self.comparisons()["rows"]
        self.assertEqual(rows[0]["kalshi_trade_url"], "https://kalshi.com/markets/kx")
        self.assertIsNone(rows[1]["kalshi_trade_url"])  # http
        self.assertIsNone(rows[1]["polymarket_trade_url"])  # evil.com


class LiveFeedTest(unittest.TestCase):
    """Validation and state run through ingest(); no broker needed."""

    def setUp(self):
        self.feed = server.LiveFeed("pres2028")

    def test_valid_message_computes_spreads(self):
        now = 1767000100.0
        self.assertTrue(self.feed.ingest(tracker_message("Vance", poly_yes=0.40, poly_no=0.70,
                                                          kalshi_yes=0.45, kalshi_no=0.55, ts=now - 5)))
        row = self.feed.status(now=now)["rows"][0]
        self.assertEqual(row["candidate"], "Vance")
        self.assertAlmostEqual(row["yes_poly_no_kalshi"], 0.05)   # 1 - (0.40 + 0.55)
        self.assertAlmostEqual(row["yes_kalshi_no_poly"], -0.15)  # 1 - (0.45 + 0.70)
        self.assertAlmostEqual(row["poly_internal"], -0.10)       # 1 - (0.40 + 0.70)
        self.assertAlmostEqual(row["best_spread"], 0.05)
        self.assertTrue(row["is_candidate"])
        self.assertNotIn("source", row)  # Only whitelisted fields are kept.

    def test_integrated_tracker_uses_independent_outcome_times(self):
        now = 1767000100.0
        message = json.loads(tracker_message("Unit", poly_yes=0.4, poly_no=0.5,
                                            kalshi_yes=0.2, kalshi_no=0.4, ts=now))
        message.update(match_id="unit-pair", section="sports")
        message["polymarket"].update(yes_ts=now, no_ts=now - 180, yes_size=10, no_size=10)
        message["kalshi"].update(yes_ts=now, no_ts=now - 180, yes_size=10, no_size=10)
        self.assertTrue(self.feed.ingest(json.dumps(message).encode()))
        row = self.feed.status(now=now)["rows"][0]
        self.assertTrue(row["stale"])
        self.assertFalse(row["is_candidate"])
        self.assertEqual(row["section"], "sports")

    def test_quiet_stream_remains_current_and_full_titles_survive(self):
        now = 1767000100.0
        message = json.loads(tracker_message("Unit [id]", poly_yes=0.4, poly_no=0.5,
                                            kalshi_yes=0.2, kalshi_no=0.4, ts=now))
        message.update(match_id="unit-pair", section="sports",
            match={"kalshi_title": "Full contract question from Kalshi?",
                   "polymarket_title": "Full contract question from Polymarket?"})
        for venue in ("kalshi", "polymarket"):
            message[venue].update(yes_ts=now-3600, no_ts=now-3600, yes_size=10, no_size=10,
                yes_stream_connected=True, no_stream_connected=True, yes_checked_at=now, no_checked_at=now)
        self.feed.ingest(json.dumps(message).encode())
        row = self.feed.status(now=now)["rows"][0]
        self.assertEqual(row["kalshi_title"], "Full contract question from Kalshi?")
        self.assertFalse(row["stale"])
        self.assertTrue(row["is_candidate"])
        self.assertTrue(self.feed.status(now=now+60)["rows"][0]["stale"])

    def test_pipeline_feed_ignores_legacy_and_removed_pairs(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tracked_pairs.json"
            path.write_text('{"unit-pair": {}}')
            feed = server.LiveFeed("market-ticks", active_pairs_path=path)
            self.assertFalse(feed.ingest(tracker_message("Old unkeyed name", poly_yes=0.4)))
            replay = json.loads(tracker_message("Old keyed record", poly_yes=0.4, ts=time.time()-1000))
            replay["match_id"] = "unit-pair"
            self.assertFalse(feed.ingest(json.dumps(replay).encode()))
            for label in ("Old outcome label", "New outcome label"):
                message = json.loads(tracker_message(label, poly_yes=0.4, ts=time.time()))
                message["match_id"] = "unit-pair"
                feed.ingest(json.dumps(message).encode())
            self.assertEqual(len(feed.status()["rows"]), 1)
            self.assertEqual(feed.status()["rows"][0]["candidate"], "unit-pair")
            path.write_text('{}')
            self.assertEqual(feed.status()["rows"], [])

    def test_live_trade_links_survive_and_unsafe_urls_are_removed(self):
        message = json.loads(tracker_message("Unit"))
        message.update(match_id="unit-pair", match={
            "kalshi_trade_url": "https://kalshi.com/markets/unit-market",
            "polymarket_trade_url": "https://polymarket.com/event/unit-market"})
        self.feed.ingest(json.dumps(message).encode())
        row = self.feed.status()["rows"][0]
        self.assertEqual(row["kalshi_trade_url"], message["match"]["kalshi_trade_url"])
        self.assertEqual(row["polymarket_trade_url"], message["match"]["polymarket_trade_url"])
        message["match"]["kalshi_trade_url"] = "javascript:alert(1)"
        message["match"]["polymarket_trade_url"] = "https://unrelated.example/market"
        self.feed.ingest(json.dumps(message).encode())
        row = self.feed.status()["rows"][0]
        self.assertIsNone(row["kalshi_trade_url"])
        self.assertIsNone(row["polymarket_trade_url"])

    def test_integrated_tracker_requires_size(self):
        now = 1767000100.0
        message = json.loads(tracker_message("Unit", poly_yes=0.4, poly_no=0.5,
                                            kalshi_yes=0.2, kalshi_no=0.4, ts=now))
        message.update(match_id="unit-pair", section="sports")
        for venue in ("kalshi", "polymarket"):
            message[venue].update(yes_ts=now, no_ts=now, yes_size=None, no_size=None)
        self.feed.ingest(json.dumps(message).encode())
        self.assertFalse(self.feed.status(now=now)["rows"][0]["is_candidate"])

    def test_fresh_positive_spread_is_candidate(self):
        now = 1767000100.0
        self.feed.ingest(tracker_message("Vance", poly_yes=0.40, poly_no=0.70, kalshi_yes=0.45, kalshi_no=0.55,
                                         ts=now - 5))
        row = self.feed.status(now=now)["rows"][0]
        self.assertTrue(row["is_candidate"])
        self.assertFalse(row["stale"])
        self.assertAlmostEqual(row["best_leg_age_seconds"], 5)

    def test_future_timestamp_is_stale_not_candidate(self):
        now = 1767000100.0
        self.feed.ingest(tracker_message("Vance", poly_yes=0.40, poly_no=0.70, kalshi_yes=0.45, kalshi_no=0.55,
                                         ts=now + 1e6))
        row = self.feed.status(now=now)["rows"][0]
        self.assertTrue(row["stale"])
        self.assertFalse(row["is_candidate"])

    def test_huge_timestamp_is_rejected_and_status_survives_extremes(self):
        huge = b'{"candidate": "X", "ts": ' + b"1" * 400 + b"}"  # Parses as an int, so the size limit must catch it.
        self.assertFalse(self.feed.ingest(huge))
        self.assertTrue(self.feed.ingest(tracker_message("Far", poly_yes=0.4, kalshi_no=0.5, ts=9.9e11)))
        self.assertTrue(self.feed.ingest(tracker_message("Past", poly_yes=0.4, kalshi_no=0.5, ts=-9.9e11)))
        self.feed.status(now=1767000100.0)
        self.feed.status()  # Must not raise.

    def test_candidate_cap_warns_once(self):
        with mock.patch.object(server, "MAX_LIVE_CANDIDATES", 1):
            self.feed.ingest(tracker_message("A", poly_yes=0.4))
            with self.assertLogs("dashboard", level="WARNING") as logs:
                for name in ("B", "C", "D"):
                    self.assertFalse(self.feed.ingest(tracker_message(name, poly_yes=0.4)))
        self.assertEqual(len(logs.output), 1)

    def test_old_legs_make_spread_stale_not_candidate(self):
        now = 1767000100.0
        self.feed.ingest(tracker_message("Vance", poly_yes=0.40, poly_no=0.70, kalshi_yes=0.45, kalshi_no=0.55,
                                         ts=now - 600))
        row = self.feed.status(now=now)["rows"][0]
        self.assertAlmostEqual(row["best_spread"], 0.05)  # The number is still shown.
        self.assertTrue(row["stale"])
        self.assertFalse(row["is_candidate"])
        self.assertAlmostEqual(row["best_leg_age_seconds"], 600)

    def test_unknown_leg_timestamp_is_stale(self):
        now = 1767000100.0
        self.feed.ingest(tracker_message("Vance", poly_yes=0.40, poly_no=0.70, kalshi_yes=0.45, kalshi_no=0.55,
                                         ts=None))
        row = self.feed.status(now=now)["rows"][0]
        self.assertIsNone(row["best_leg_age_seconds"])
        self.assertTrue(row["stale"])
        self.assertFalse(row["is_candidate"])

    def test_null_prices_give_null_spreads(self):
        self.feed.ingest(tracker_message("Newsom", poly_yes=0.5, poly_no=None))
        row = self.feed.status()["rows"][0]
        self.assertIsNone(row["kalshi"]["yes_buy"])
        self.assertIsNone(row["poly_internal"])
        self.assertIsNone(row["best_spread"])
        self.assertFalse(row["is_candidate"])

    def test_rows_sorted_best_spread_first_nulls_last(self):
        self.feed.ingest(tracker_message("Low", poly_yes=0.6, poly_no=0.6, kalshi_yes=0.6, kalshi_no=0.6))
        self.feed.ingest(tracker_message("Empty"))
        self.feed.ingest(tracker_message("High", poly_yes=0.3, poly_no=0.3, kalshi_yes=0.3, kalshi_no=0.3))
        names = [row["candidate"] for row in self.feed.status()["rows"]]
        self.assertEqual(names, ["High", "Low", "Empty"])

    def test_bad_messages_are_rejected(self):
        bad = {
            "oversize": b"{" + b" " * (64 * 1024) + b"}",
            "non-json": b"not json",
            "deep nesting": ("[" * 20000 + "]" * 20000).encode(),  # Under 64 KB, so the parser must reject it.
            "not an object": b"[1, 2]",
            "price 1.5": tracker_message("X", poly_yes=1.5, poly_no=0.5),
            "price NaN": b'{"candidate": "X", "polymarket": {"yes_buy": NaN, "no_buy": 0.5}}',
            "price string": tracker_message("X").replace(b"null", b'"0.4"', 1),
            "price bool": b'{"candidate": "X", "polymarket": {"yes_buy": true, "no_buy": 0.5}}',
            "candidate 500 chars": tracker_message("c" * 500, poly_yes=0.4),
            "candidate missing": b'{"polymarket": {"yes_buy": 0.4}}',
            "venue not a dict": b'{"candidate": "X", "polymarket": 5}',
            "venue null": b'{"candidate": "X", "kalshi": null}',
            "ts string": b'{"candidate": "X", "ts": "now"}',
        }
        for label, payload in bad.items():
            with self.subTest(label):
                self.assertFalse(self.feed.ingest(payload))
        self.assertEqual(self.feed.status()["rows"], [])

    def test_candidate_cap_ignores_new_names_only(self):
        with mock.patch.object(server, "MAX_LIVE_CANDIDATES", 2):
            self.feed.ingest(tracker_message("A", poly_yes=0.4))
            self.feed.ingest(tracker_message("B", poly_yes=0.4))
            self.assertFalse(self.feed.ingest(tracker_message("C", poly_yes=0.4)))
            self.assertTrue(self.feed.ingest(tracker_message("A", poly_yes=0.5)))  # Known names still update.
        self.assertEqual(sorted(row["candidate"] for row in self.feed.status()["rows"]), ["A", "B"])

    def test_history_is_capped_per_candidate(self):
        with mock.patch.object(server, "LIVE_POINTS", 3):
            feed = server.LiveFeed("t")
            for step in range(5):
                feed.ingest(tracker_message("A", poly_yes=0.1 * step, ts=1767000000.0 + step))
        points = feed.history("A")
        self.assertEqual(len(points), 3)
        self.assertEqual(points[-1]["ts"], 1767000004.0)
        self.assertEqual(set(points[0]), {"ts", "poly_yes", "poly_no", "kalshi_yes", "kalshi_no"})
        self.assertEqual(feed.history("unknown"), [])

    def test_consumer_without_confluent_reports_fixed_reason(self):
        with mock.patch.dict(sys.modules, {"confluent_kafka": None}):
            server.run_consumer(self.feed, "localhost:9092", "pres2028")
        status = self.feed.status()
        self.assertFalse(status["available"])
        self.assertEqual(status["reason"], "confluent-kafka not installed")
        self.assertTrue(status["error"])

    def test_consumer_ingests_and_backs_off_on_errors(self):
        good = tracker_message("Vance", poly_yes=0.4, poly_no=0.6, ts=time.time())

        class StopLoop(BaseException):  # Not an Exception, so the consumer loop does not swallow it.
            pass

        class FakeMessage:
            def __init__(self, value=None, error=None):
                self._value, self._error = value, error

            def error(self):
                return self._error

            def value(self):
                return self._value

        class FakeConsumer:
            created = []

            def __init__(self, conf):
                self.conf, self.polls = conf, 0
                FakeConsumer.created.append(self)

            def subscribe(self, topics):
                self.topics = topics

            def list_topics(self, topic=None, timeout=-1):
                # The first consumer's metadata request fails, as with an unreachable broker.
                if len(FakeConsumer.created) == 1:
                    raise OSError("broker down")

            def poll(self, timeout):
                self.polls += 1
                if self.polls == 1:
                    return FakeMessage(value=good)
                raise StopLoop()

            def close(self):
                # The first consumer also fails to close; the loop must keep going anyway.
                if len(FakeConsumer.created) == 1:
                    raise RuntimeError("close failed")

        fake = types.SimpleNamespace(Consumer=FakeConsumer, KafkaError=types.SimpleNamespace(_PARTITION_EOF=-191))
        self.feed.ingest(tracker_message("Old", poly_yes=0.4, ts=time.time()))  # Must be cleared on connect.
        with mock.patch.dict(sys.modules, {"confluent_kafka": fake}), \
                mock.patch.object(server.time, "sleep") as sleep:
            with self.assertRaises(StopLoop):
                server.run_consumer(self.feed, "localhost:9092", "pres2028")
        sleep.assert_called_once_with(1)
        self.assertEqual(len(FakeConsumer.created), 2)
        second = FakeConsumer.created[1]
        self.assertEqual(second.topics, ["pres2028"])
        self.assertTrue(second.conf["group.id"].startswith("dashboard-"))
        self.assertEqual(second.conf["auto.offset.reset"], "earliest")
        self.assertIs(second.conf["enable.auto.commit"], False)
        self.assertEqual([row["candidate"] for row in self.feed.status()["rows"]], ["Vance"])
        self.assertEqual(self.feed.status()["state"], "connected")


class LiveHttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.feed = server.LiveFeed("pres2028")
        now = time.time()
        cls.feed.ingest(tracker_message("Vance", poly_yes=0.40, poly_no=0.70, kalshi_yes=0.45, kalshi_no=0.55,
                                        ts=now))
        cls.feed.ingest(tracker_message("Newsom", poly_yes=0.50, poly_no=0.50, kalshi_yes=0.52, kalshi_no=0.49,
                                        ts=now))
        cls.ctx = running(Path(cls.tmp.name), live=cls.feed)
        cls.srv = cls.ctx.__enter__()
        cls.port = cls.srv.server_port

    @classmethod
    def tearDownClass(cls):
        cls.ctx.__exit__(None, None, None)
        cls.tmp.cleanup()

    def get_json(self, path):
        status, _, body = http_get(self.port, path)
        return status, json.loads(body)

    def test_api_live_rows_and_topic(self):
        status, body = self.get_json("/api/live")
        self.assertEqual(status, 200)
        self.assertTrue(body["available"])
        self.assertEqual(body["topic"], "pres2028")
        self.assertEqual([row["candidate"] for row in body["rows"]], ["Vance", "Newsom"])
        self.assertTrue(body["rows"][0]["is_candidate"])
        self.assertTrue(body["last_message_at"].endswith("+00:00"))

    def test_api_summary_has_live_entry(self):
        _, body = self.get_json("/api/summary")
        self.assertEqual(body["live"]["available"], True)
        self.assertEqual(body["live"]["rows"], 2)
        self.assertEqual(body["live"]["state"], "connecting")  # Enabled, but no consumer has connected yet.
        self.assertFalse(body["live"]["error"])

    def test_live_history_points(self):
        status, body = self.get_json("/api/live/history?candidate=Vance")
        self.assertEqual(status, 200)
        self.assertEqual(len(body["rows"]), 1)
        self.assertEqual(body["rows"][0]["poly_yes"], 0.4)
        self.assertEqual(body["rows"][0]["kalshi_no"], 0.55)

    def test_live_history_unknown_candidate_is_empty(self):
        status, body = self.get_json("/api/live/history?candidate=Nobody")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"rows": []})

    def test_live_history_validates_candidate(self):
        for path in ("/api/live/history", "/api/live/history?candidate=", "/api/live/history?candidate=" + "x" * 201):
            status, body = self.get_json(path)
            self.assertEqual(status, 400, path)
            self.assertIn("error", body)

    def test_live_history_does_not_echo_candidate(self):
        status, _, body = http_get(self.port, "/api/live/history?candidate=%3Cscript%3E")
        self.assertEqual(status, 200)
        self.assertNotIn(b"script", body)


if __name__ == "__main__":
    unittest.main()
