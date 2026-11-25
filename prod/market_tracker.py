import argparse
import asyncio
import base64
import json
import os
import sys
import time
from pathlib import Path

import requests
import websockets
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewPartitions, NewTopic
import re

# ---------- config ----------
BOOTSTRAP = "localhost:9092"

# Path to the .txt file downloaded from Kalshi (private key + key id).
# Uses the local .secrets file by default; a flag or environment variable can override it.
DEFAULT_KEY_FILE = Path(__file__).resolve().parents[1] / ".secrets" / "kalshi-key.txt"
KALSHI_KEY_FILE = os.environ.get("KALSHI_KEY_FILE") or (
    str(DEFAULT_KEY_FILE) if DEFAULT_KEY_FILE.is_file() else None
)

# Filled in by load_kalshi_credentials()
KALSHI_KEY_ID = None
KALSHI_PRIVATE_KEY = None

KALSHI_REST = "https://api.elections.kalshi.com/trade-api/v2"
KALSHI_WS = "wss://api.elections.kalshi.com/trade-api/ws/v2"
POLY_GAMMA = "https://gamma-api.polymarket.com/markets"
POLY_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

SKIP_VALUES = ("none", "-", "")

# ---------- runtime state ----------
TOPIC = None
producer = None
VERBOSE = False
KALSHI_ENABLED = False

# One entry per candidate; the list index doubles as the Kafka partition.
candidates = []  # [{"candidate", "partition", "polymarket", "kalshi"}, ...]
poly_tokens = {}  # token_id -> (candidate_idx, "yes" / "no")
kalshi_tickers = {}  # ticker -> candidate_idx
kalshi_seed = {}  # candidate_idx -> {"yes_buy": float, "no_buy": float}


# ---------- REST discovery ----------
def get_poly(idx, slug):
    r = requests.get(POLY_GAMMA, params={"slug": slug}, timeout=10).json()
    if not r:
        sys.exit(f"Polymarket market {slug!r} not found")
    m = r[0]
    outcomes = json.loads(m["outcomes"])
    tokens = json.loads(m["clobTokenIds"])
    if len(tokens) != 2:
        sys.exit(f"Polymarket market {slug!r} is not a binary Yes/No market")
    yi = outcomes.index("Yes") if "Yes" in outcomes else 0
    poly_tokens[tokens[yi]] = (idx, "yes")
    poly_tokens[tokens[1 - yi]] = (idx, "no")


def get_kalshi(idx, ticker):
    r = requests.get(f"{KALSHI_REST}/markets/{ticker}", timeout=10)
    if r.status_code != 200:
        sys.exit(f"Kalshi market {ticker!r} not found (HTTP {r.status_code})")
    kalshi_tickers[ticker] = idx

    m = r.json().get("market", {})
    seed = {}
    for side, field in (("yes_buy", "yes_ask_dollars"), ("no_buy", "no_ask_dollars")):
        v = m.get(field)
        if v not in (None, ""):
            seed[side] = float(v)  # may arrive as a string like "0.5600"
    if seed:
        kalshi_seed[idx] = seed


def ensure_topic(num_partitions):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    md = admin.list_topics(timeout=10).topics
    if TOPIC not in md:
        admin.create_topics(
            [NewTopic(TOPIC, num_partitions=num_partitions, replication_factor=1)]
        )[TOPIC].result()
    elif len(md[TOPIC].partitions) < num_partitions:
        admin.create_partitions([NewPartitions(TOPIC, num_partitions)])[TOPIC].result()
    time.sleep(1)


# ---------- update + emit ----------
def update(idx, venue, values, source):
    state = candidates[idx]
    v = state[venue]
    changed = False
    for side, price in values.items():
        if price is not None and v[side] != price:
            v[side] = price
            changed = True
    if not changed:
        return
    now = time.time()
    v["ts"] = now
    payload = {**state, "source": source, "ts": now}
    data = json.dumps(payload)
    if VERBOSE:
        print(data)
    producer.produce(
        TOPIC, key=state["candidate"], value=data, partition=state["partition"]
    )
    producer.poll(0)


# ---------- Polymarket socket (one connection for all candidates) ----------
async def run_polymarket():
    async with websockets.connect(POLY_WS) as ws:
        await ws.send(
            json.dumps(
                {
                    "type": "market",
                    "assets_ids": list(poly_tokens),
                    "custom_feature_enabled": True,
                }
            )
        )

        async def ping():
            while True:
                await asyncio.sleep(10)
                await ws.send("PING")

        pinger = asyncio.create_task(ping())
        try:
            async for raw in ws:
                if raw == "PONG":
                    continue
                data = json.loads(raw)
                for msg in data if isinstance(data, list) else [data]:
                    t = msg.get("event_type")
                    if t == "book":
                        # initial snapshot: best ask = lowest ask price
                        asks = [float(a["price"]) for a in msg.get("asks", [])]
                        hit = poly_tokens.get(msg.get("asset_id"))
                        if hit and asks:
                            idx, side = hit
                            update(
                                idx,
                                "polymarket",
                                {f"{side}_buy": min(asks)},
                                "polymarket",
                            )
                        continue
                    if t == "best_bid_ask":
                        items = [msg]
                    elif t == "price_change":
                        items = msg.get("price_changes", [])
                    else:
                        items = []
                    for it in items:
                        hit = poly_tokens.get(it.get("asset_id"))
                        ask = it.get("best_ask")
                        if hit and ask not in (None, ""):
                            idx, side = hit
                            update(
                                idx,
                                "polymarket",
                                {f"{side}_buy": float(ask)},
                                "polymarket",
                            )
        finally:
            pinger.cancel()


def load_kalshi_credentials(path):
    """Parse the Kalshi download:

    -----BEGIN RSA PRIVATE KEY-----
    <base64 lines>
    -----END RSA PRIVATE KEY-----

    API Key ID            <- heading
    <the key id>
    """
    global KALSHI_KEY_ID, KALSHI_PRIVATE_KEY
    from cryptography.hazmat.primitives import serialization

    with open(path, "r", encoding="utf-8") as f:
        text = f.read()

    m = re.search(
        r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----",
        text,
        re.S,
    )
    if not m:
        raise ValueError("no PEM private key block found")
    pem = m.group(0)

    # Everything after the END line: a heading, then the key id on the next line
    rest = [ln.strip() for ln in text[m.end() :].splitlines() if ln.strip()]
    key_id = None
    for i, ln in enumerate(rest):
        if "Key ID" in ln:
            key_id = rest[i + 1]
            break
    if key_id is None and rest:  # no recognizable heading: fall back to last line
        key_id = rest[-1]
    if not key_id:
        raise ValueError("no API key id found after the private key")

    from cryptography.hazmat.primitives.asymmetric import ed25519

    KALSHI_PRIVATE_KEY = serialization.load_pem_private_key(pem.encode(), password=None)
    if not isinstance(KALSHI_PRIVATE_KEY, ed25519.Ed25519PrivateKey):
        raise ValueError(
            f"expected an Ed25519 key, got {type(KALSHI_PRIVATE_KEY).__name__}"
        )
    KALSHI_KEY_ID = key_id


def kalshi_headers():
    ts = str(int(time.time() * 1000))
    sig = KALSHI_PRIVATE_KEY.sign((ts + "GET" + "/trade-api/ws/v2").encode())
    return {
        "KALSHI-ACCESS-KEY": KALSHI_KEY_ID,
        "KALSHI-ACCESS-TIMESTAMP": ts,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
    }


async def run_kalshi():
    async with websockets.connect(KALSHI_WS, additional_headers=kalshi_headers()) as ws:
        await ws.send(
            json.dumps(
                {
                    "id": 1,
                    "cmd": "subscribe",
                    "params": {
                        "channels": ["ticker"],
                        "market_tickers": list(kalshi_tickers),
                    },
                }
            )
        )
        async for raw in ws:
            msg = json.loads(raw)
            if msg.get("type") != "ticker":
                continue
            d = msg["msg"]
            idx = kalshi_tickers.get(d.get("market_ticker"))
            if idx is None:
                continue
            ya, na = d.get("yes_ask_dollars"), d.get("no_ask_dollars")
            if ya is not None and na is not None:
                update(idx, "kalshi", {"yes_buy": ya, "no_buy": na}, "kalshi")


# ---------- reconnect wrapper ----------
async def forever(fn):
    delay = 1
    while True:
        try:
            await fn()
        except Exception as e:
            print(f"{fn.__name__} dropped: {e!r}; retry in {delay}s")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


# ---------- main ----------
def split(s):
    return [x.strip() for x in s.split(",")]


async def main(a):
    global TOPIC, producer, KALSHI_ENABLED
    TOPIC = a.topic
    producer = Producer({"bootstrap.servers": BOOTSTRAP})

    names = split(a.names)
    polys = split(a.poly_markets)
    kalshis = split(a.kalshi_markets)

    # A single "none" means: no Kalshi for anyone
    if len(kalshis) == 1 and kalshis[0].lower() in SKIP_VALUES:
        kalshis = ["none"] * len(names)

    if not (len(names) == len(polys) == len(kalshis)):
        sys.exit(
            f"Counts must match: {len(names)} names, {len(polys)} polymarket "
            f"slugs, {len(kalshis)} kalshi tickers (use 'none' or '-' to skip "
            f"an individual Kalshi entry)"
        )
    if len(set(names)) != len(names):
        sys.exit("Candidate names must be unique")

    creds_ok = False
    key_file = a.kalshi_key_file or KALSHI_KEY_FILE
    if key_file:
        try:
            load_kalshi_credentials(key_file)
            creds_ok = True
        except Exception as e:
            sys.exit(f"Could not load Kalshi credentials from {key_file!r}: {e}")

    for idx, (name, slug, ticker) in enumerate(zip(names, polys, kalshis)):
        candidates.append(
            {
                "candidate": name,
                "partition": idx,  # auto-assigned
                "polymarket": {"yes_buy": None, "no_buy": None, "ts": None},
                "kalshi": {"yes_buy": None, "no_buy": None, "ts": None},
            }
        )
        get_poly(idx, slug)
        if ticker.lower() not in SKIP_VALUES and creds_ok:
            get_kalshi(idx, ticker)

    KALSHI_ENABLED = bool(kalshi_tickers)
    if not KALSHI_ENABLED:
        print("Kalshi disabled (no tickers or no key file); kalshi fields will be null")

    ensure_topic(len(candidates))
    for idx, seed in kalshi_seed.items():
        update(idx, "kalshi", seed, "kalshi_rest")
    for c in candidates:
        print(f"Tracking {c['candidate']!r} -> {TOPIC} partition {c['partition']}")

    tasks = [forever(run_polymarket)]
    if KALSHI_ENABLED:
        tasks.append(forever(run_kalshi))
    try:
        await asyncio.gather(*tasks)
    finally:
        producer.flush(5)


def legacy_topic_allowed(topic):
    """The old explicit-list format must not write into production pipeline topics."""
    from settings import stage_settings

    reserved = {
        stage_settings(stage).output_topic
        for stage in ("events", "markets", "quotes", "tracker")
    }
    return topic not in reserved


async def run_pipeline_tracker():
    """Default mode: use the matches produced by the pipeline, not manual lists."""
    from helpers.websocket_tracker import WebSocketTracker
    from settings import stage_settings

    if not KALSHI_KEY_FILE:
        raise RuntimeError(
            "Add .secrets/kalshi-key.txt or set KALSHI_KEY_FILE for Kalshi WebSockets"
        )
    load_kalshi_credentials(KALSHI_KEY_FILE)
    await WebSocketTracker(stage_settings("tracker"), kalshi_headers).run()


if __name__ == "__main__":
    if len(sys.argv) == 1:
        try:
            asyncio.run(run_pipeline_tracker())
        except KeyboardInterrupt:
            pass
        sys.exit(0)

    # Keep Maanush's original explicit-list command available.
    ap = argparse.ArgumentParser(
        description="Stream Polymarket/Kalshi prices for several candidates "
        "into one Kafka topic (one partition per candidate, "
        "in the order given)."
    )
    ap.add_argument("topic", help="Kafka topic to publish to")
    ap.add_argument("poly_markets", help="Comma-separated Polymarket slugs")
    ap.add_argument(
        "kalshi_markets",
        help="Comma-separated Kalshi tickers, same order; use "
        '"none" or "-" for an entry to skip, or a lone "none" '
        "to skip Kalshi entirely",
    )
    ap.add_argument("names", help="Comma-separated candidate names, same order")
    ap.add_argument("--bootstrap", default=None, help="Kafka bootstrap servers")
    ap.add_argument(
        "--kalshi-key-file",
        default=None,
        help="Path to the .txt file downloaded from Kalshi (private key + API key id)",
    )
    ap.add_argument("--verbose", action="store_true", help="Print each message sent")
    a = ap.parse_args()
    if not legacy_topic_allowed(a.topic):
        ap.error(
            "For pipeline topics, run prod/market_tracker.py without arguments. Legacy lists need a separate topic."
        )

    if a.bootstrap:
        BOOTSTRAP = a.bootstrap
    VERBOSE = a.verbose

    try:
        asyncio.run(main(a))
    except KeyboardInterrupt:
        pass
