"""Tests for the read-only dashboard server. Run from the repo root:
python -m unittest dashboard/test_server.py -v
"""

import contextlib
import http.client
import json
import socket
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import server  # noqa: E402

UTC = timezone.utc
STATIC = Path(__file__).resolve().parent / "static"
SECTIONS = {
    "nba-2027": {"section": "Sports", "subsection": "Basketball", "title": "2027 NBA",
                 "kalshi_event_ticker": "KXNBA-27", "polymarket_event_slug": "nba-2027"},
    "pres-2028": {"section": "Politics", "subsection": "Elections", "title": "2028 president",
                  "kalshi_event_ticker": "KXPRES-28", "polymarket_event_slug": "pres-2028"},
}
HISTORY_LINES = [
    {"exchange": "kalshi", "contract_id": "KX-1", "bid": 0.14, "ask": 0.15, "fetched_at": "2026-11-23T10:00:00+00:00", "outcome": "YES", "schema_version": 1},
    {"exchange": "kalshi", "contract_id": "KX-1", "bid": 0.16, "ask": 0.17, "fetched_at": "2026-11-23T10:05:00+00:00", "outcome": "YES", "schema_version": 1},
    {"exchange": "polymarket", "contract_id": "0xabc", "bid": 0.15, "ask": 0.16, "fetched_at": "2026-11-23T10:06:00+00:00", "outcome": "YES", "schema_version": 1},
]


def write_fixture(data_dir, events_file):
    """Writes every source the server reads: Spark-style directory, plain file, JSON Lines with a bad line."""
    latest = data_dir / "latest-quotes"
    latest.mkdir(parents=True)
    matches_dir = data_dir / "quote_matches.parquet"
    matches_dir.mkdir()
    (matches_dir / "_SUCCESS").write_text("")
    pq.write_table(pa.table({
        "match_id": ["m1", "m2"], "kalshi_title": ["NBA OKC", "NBA BOS"],
        "polymarket_title": ["OKC wins", "BOS wins"], "kalshi_yes_label": ["OKC", "BOS"],
        "polymarket_yes_label": ["OKC", "BOS"], "kalshi_contract_id": ["KX-1", "KX-2"],
        "polymarket_contract_id": ["0xabc", "0xdef"], "cosine_similarity": [0.95, 0.91],
        "status": ["needs_review", "needs_review"],
    }), matches_dir / "part-00000.parquet")
    fetched = [datetime(2026, 11, 23, 10, 0, tzinfo=UTC), datetime(2026, 11, 23, 10, 1, tzinfo=UTC)]
    pq.write_table(pa.table({
        "exchange": ["kalshi", "polymarket"], "contract_id": ["KX-1", "0xabc"],
        "bid": [0.14, float("nan")], "ask": [0.15, 0.16], "bid_size": [10.0, None], "ask_size": [20.0, 5.0],
        "exchange_timestamp": pa.array([None, None], pa.timestamp("ns", tz="UTC")),
        "error": [None, "HTTPError: 500"],
        "fetched_at": pa.array(fetched, pa.timestamp("us", tz="UTC")),
    }), latest / "quotes.parquet")
    pq.write_table(pa.table({
        "match_id": ["m1", "m1"], "kalshi_title": ["NBA OKC", "NBA OKC"], "kalshi_yes_label": ["OKC", "OKC"],
        "polymarket_title": ["OKC wins", "OKC wins"], "polymarket_yes_label": ["OKC", "OKC"],
        "cosine_similarity": [0.95, 0.95], "match_status": ["needs_review", "needs_review"],
        "buy_yes_exchange": ["kalshi", "polymarket"], "buy_no_exchange": ["polymarket", "kalshi"],
        "buy_yes_ask": [0.15, 0.16], "buy_no_ask": [0.84, float("nan")], "total_cost": [0.99, None],
        "gross_spread": [0.01, None], "spread_after_buffer": [0.01, None], "top_size": [5.0, None],
        "gross_profit_at_top_size": [0.05, None], "recent_snapshot": [True, False],
        "is_candidate": [True, False], "quote_error": [None, None],
    }), latest / "comparisons.parquet")
    lines = [json.dumps(record) for record in HISTORY_LINES]
    lines.insert(1, "{this line is not json")
    (data_dir / "kafka-quotes.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    events_file.write_text(json.dumps(SECTIONS), encoding="utf-8")


@contextlib.contextmanager
def running(data_dir, events_file):
    srv = server.make_server("127.0.0.1", 0, data_dir, events_file)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        yield srv
    finally:
        srv.shutdown()
        srv.server_close()


class DashboardTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        cls.data = cls.root / "data"
        cls.events = cls.root / "sections.json"
        write_fixture(cls.data, cls.events)
        cls.ctx = running(cls.data, cls.events)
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
        for path in ("/", "/static/app.js", "/api/summary", "/nope"):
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
        self.assertEqual(self.get("/static/style.css")[1]["Content-Type"], "text/css; charset=utf-8")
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
        for path in ("/static/../server.py", "/static/%2e%2e/server.py", "/static/..%2fserver.py",
                     "/static/index.html", "/../server.py", "/static/"):
            status, _, body = self.get(path)
            self.assertEqual(status, 404, path)
            self.assertNotIn(b"def ", body)

    def test_errors_do_not_leak_paths(self):
        status, _, body = self.get("/api/history?limit=abc")
        self.assertEqual(status, 400)
        self.assertNotIn(str(self.root).encode(), body)
        self.assertNotIn(b"Traceback", body)

    def test_frontend_has_no_html_sinks_or_inline_code(self):
        js = (STATIC / "app.js").read_text(encoding="utf-8")
        for sink in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
            self.assertNotIn(sink, js)
        html = (STATIC / "index.html").read_text(encoding="utf-8")
        self.assertNotIn("style=", html)
        self.assertNotIn("<style", html)
        self.assertEqual(html.count("<script"), 1)
        self.assertNotRegex(html, r"\son[a-z]+=")
        self.assertNotIn("http://", html.replace("http://www.w3.org", ""))
        self.assertNotIn("https://", html)

    # Routing

    def test_index_and_static_files_served(self):
        status, _, body = self.get("/")
        self.assertEqual(status, 200)
        self.assertIn(b"Cross-Market", body)
        self.assertEqual(self.get("/static/app.js")[0], 200)
        self.assertEqual(self.get("/static/style.css")[0], 200)

    def test_unknown_path_is_json_404(self):
        status, body = self.get_json("/api/nothing")
        self.assertEqual(status, 404)
        self.assertIn("error", body)

    # Data

    def test_summary_counts_and_candidates(self):
        status, body = self.get_json("/api/summary")
        self.assertEqual(status, 200)
        sources = body["sources"]
        self.assertEqual(sources["events"]["rows"], 2)
        self.assertEqual(sources["matches"]["rows"], 2)
        self.assertEqual(sources["quotes"]["rows"], 2)
        self.assertEqual(sources["comparisons"]["rows"], 2)
        self.assertEqual(sources["history"]["rows"], 4)  # summary counts non-blank lines, malformed included (shortcut)
        for name, info in sources.items():
            self.assertTrue(info["available"], name)
            self.assertTrue(info["modified_at"].endswith("+00:00"), name)
        self.assertEqual(body["candidates"], 1)
        self.assertEqual(body["errors"], 0)

    def test_events_from_sections_file(self):
        status, body = self.get_json("/api/events")
        self.assertEqual(status, 200)
        self.assertTrue(body["available"])
        keys = {row["event_key"] for row in body["rows"]}
        self.assertEqual(keys, {"nba-2027", "pres-2028"})

    def test_matches_read_from_spark_directory(self):
        status, body = self.get_json("/api/matches")
        self.assertEqual(status, 200)
        self.assertEqual(body["total"], 2)
        self.assertEqual(body["rows"][0]["match_id"], "m1")
        self.assertIn("cosine_similarity", body["rows"][0])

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
        self.assertIsNone(body["rows"][1]["buy_no_ask"])

    def test_history_skips_malformed_and_defaults(self):
        status, body = self.get_json("/api/history")
        self.assertEqual(status, 200)
        self.assertEqual(body["total"], 3)
        self.assertEqual([r["contract_id"] for r in body["rows"]], ["KX-1", "KX-1", "0xabc"])

    def test_history_limit_last_n_and_clamping(self):
        _, body = self.get_json("/api/history?limit=1")
        self.assertEqual(len(body["rows"]), 1)
        self.assertEqual(body["rows"][0]["contract_id"], "0xabc")  # newest record
        _, body = self.get_json("/api/history?limit=0")
        self.assertEqual(len(body["rows"]), 1)
        _, body = self.get_json("/api/history?limit=-5")
        self.assertEqual(len(body["rows"]), 1)
        status, body = self.get_json("/api/history?limit=999999")
        self.assertEqual(status, 200)
        self.assertEqual(len(body["rows"]), 3)

    def test_history_non_int_limit_is_400(self):
        status, body = self.get_json("/api/history?limit=abc")
        self.assertEqual(status, 400)
        self.assertEqual(body["error"], "limit must be an integer")


class MissingAndBrokenDataTest(unittest.TestCase):
    def test_empty_data_dir_is_not_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with running(root / "empty", root / "missing.json") as srv:
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                for path in ("/api/summary", "/api/events", "/api/matches", "/api/quotes",
                             "/api/comparisons", "/api/history"):
                    conn.request("GET", path, headers={"Host": f"localhost:{srv.server_port}"})
                    response = conn.getresponse()
                    body = json.loads(response.read())
                    self.assertEqual(response.status, 200, path)
                    if path != "/api/summary":
                        self.assertFalse(body["available"], path)
                        self.assertEqual(body["rows"], [], path)
                    else:
                        self.assertEqual(body["errors"], 0)
                        self.assertEqual(body["candidates"], 0)
                conn.close()

    def test_corrupt_file_reports_error_without_details(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "latest-quotes").mkdir(parents=True)
            (root / "latest-quotes" / "quotes.parquet").write_bytes(b"not parquet")
            with running(root, root / "missing.json") as srv:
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

    def test_deep_nesting_and_nested_values_do_not_break_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            good = json.dumps(HISTORY_LINES[0])
            lines = [good, "[" * 100000, json.dumps({"exchange": "kalshi", "contract_id": "X", "bid": {"nested": 1}}),
                     json.dumps(HISTORY_LINES[2])]
            (root / "kafka-quotes.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
            with running(root, root / "missing.json") as srv:
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=10)
                conn.request("GET", "/api/history", headers={"Host": f"localhost:{srv.server_port}"})
                body = json.loads(conn.getresponse().read())
                conn.request("GET", "/api/summary", headers={"Host": f"localhost:{srv.server_port}"})
                summary_body = json.loads(conn.getresponse().read())
                conn.close()
                self.assertTrue(body["available"])
                self.assertFalse(body["error"])
                self.assertEqual([r["contract_id"] for r in body["rows"]], ["KX-1", "0xabc"])
                self.assertEqual(summary_body["errors"], 0)

    def test_row_cap_keeps_best_spreads(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "latest-quotes").mkdir(parents=True)
            spreads = [0.01, 0.09, None, 0.05, 0.02, 0.07]
            pq.write_table(pa.table({"spread_after_buffer": spreads, "n": list(range(len(spreads)))}),
                           root / "latest-quotes" / "comparisons.parquet")
            with running(root, root / "missing.json") as srv, mock.patch.object(server, "ROW_CAP", 3):
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                conn.request("GET", "/api/comparisons", headers={"Host": f"localhost:{srv.server_port}"})
                body = json.loads(conn.getresponse().read())
                conn.close()
                self.assertEqual(body["total"], 6)
                self.assertEqual([row["spread_after_buffer"] for row in body["rows"]], [0.09, 0.07, 0.05])

    def test_row_cap_at_10000(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "latest-quotes").mkdir(parents=True)
            count = 10001
            pq.write_table(pa.table({"is_candidate": [True] * count, "n": list(range(count))}),
                           root / "latest-quotes" / "comparisons.parquet")
            with running(root, root / "missing.json") as srv:
                conn = http.client.HTTPConnection("127.0.0.1", srv.server_port, timeout=5)
                conn.request("GET", "/api/comparisons", headers={"Host": f"localhost:{srv.server_port}"})
                body = json.loads(conn.getresponse().read())
                conn.close()
                self.assertEqual(body["total"], 10001)
                self.assertEqual(len(body["rows"]), 10000)


if __name__ == "__main__":
    unittest.main()
