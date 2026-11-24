# Dashboard

Read-only local dashboard over the files the pipeline already writes. It never calls exchange APIs, runs pipeline scripts, or writes data.

## Install and run

```bash
python -m pip install -r dashboard/requirements.txt
python dashboard/server.py                 # http://localhost:8050
python dashboard/server.py --data-dir path/to/data --port 8080
```

Default data directory: `Cleanup/data`. Missing files show as "no data yet", not errors.

## What it shows

- Pipeline strip: events, matches, quotes, and opportunities, with row counts and freshness.
- Opportunities: directional comparisons sorted by spread, with candidate, similarity, and text filters.
- Quotes, contract history (bid/ask chart from Kafka), and the events list.

## Security notes

- Binds to `127.0.0.1` by default. A non-loopback `--host` prints a warning.
- Only `localhost`, `127.0.0.1`, and `[::1]` (with the port) are accepted in the Host header.
- Strict Content-Security-Policy, no CORS headers, and `no-store` caching on API responses.
- Only GET is served. Static files come from a fixed list, so no URL can read other paths.
- Errors return a generic message; details go to the server log only.

Tests: `python -m unittest dashboard/test_server.py -v` from the repo root.
