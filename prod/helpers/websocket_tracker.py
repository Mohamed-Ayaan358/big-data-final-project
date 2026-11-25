"""Collect matched contracts over WebSockets and publish their latest books."""

import asyncio
import json
import os
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import websockets
from confluent_kafka import Producer

from helpers.kafka import create_consumer, ensure_topics, json_default
from helpers.live_quotes import (
    OrderBooks,
    empty_quote,
    load_pairs,
    load_seed,
    merge_quote,
    save_json,
    tracker_record,
    timestamp,
)
from helpers.matching import compatible_outcomes
from settings import KAFKA_PARTITIONS, LOG_TIMEZONE, WEBSOCKET_STATUS_SECONDS

POLY_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
KALSHI_WS = "wss://api.elections.kalshi.com/trade-api/ws/v2"


def log_time(value=None):
    return (
        timestamp(value)
        .astimezone(ZoneInfo(LOG_TIMEZONE))
        .strftime("%Y-%m-%d %H:%M:%S %Z")
    )


class WebSocketTracker:
    """One connection per exchange; Kafka supplies the contract IDs automatically."""

    def __init__(self, config, kalshi_headers):
        self.config = config
        self.kalshi_headers = kalshi_headers
        self.section = os.environ.get("BD_SECTION", "all")
        self.pairs = {}
        self.cache = load_seed(config.data_dir)
        self.books = OrderBooks()
        self.version = 0
        self.delivery_errors = []
        self.activity = {
            venue: dict(
                state="waiting",
                connections=0,
                messages=0,
                received_bytes=0,
                last_record=None,
                updates=0,
                last_update=None,
                last_health=None,
                previous_updates=0,
            )
            for venue in ("kalshi", "polymarket")
        }
        self.producer = Producer(
            {
                "bootstrap.servers": config.broker,
                "enable.idempotence": True,
                "message.timeout.ms": 15000,
            }
        )
        for pair in load_pairs(config.data_dir, self.section).values():
            self.add_pair(pair)

    def add_pair(self, pair):
        if (
            not compatible_outcomes(pair)
            or float(pair.get("cosine_similarity", 0)) <= self.config.threshold
            or self.section != "all"
            and pair.get("section") != self.section
        ):
            return False
        if not all(
            pair.get(k)
            for k in ("match_id", "kalshi_contract_id", "polymarket_contract_id")
        ):
            return False
        old = self.pairs.get(pair["match_id"])
        pair = {**(old or {}), **pair}
        if old == pair:
            return False
        self.pairs[pair["match_id"]] = dict(pair)
        self.version += 1
        print(f"Tracking {len(self.pairs)} matched pairs via WebSockets", flush=True)
        return True

    def identifiers(self, venue):
        fields = (
            ("kalshi_contract_id",)
            if venue == "kalshi"
            else ("polymarket_contract_id", "polymarket_no_token_id")
        )
        return {
            str(pair[field])
            for pair in self.pairs.values()
            for field in fields
            if pair.get(field)
        }

    def delivered(self, error, message):
        if error:
            self.delivery_errors.append(str(error))

    def status_lines(self, elapsed):
        """Book updates prove price traffic; a quiet connection can still be healthy."""
        now = time.monotonic()
        report_time = log_time()
        lines = []
        for venue, stats in self.activity.items():
            last = stats["last_update"]
            age = f"{max(0, now - last):.1f}s ago" if last is not None else "waiting"
            proof = stats.get("last_health")
            health = (
                f"{max(0, now - proof):.1f}s ago" if proof is not None else "waiting"
            )
            count = stats["updates"] - stats["previous_updates"]
            lines.append(
                f"[WEB SOCKET CALL] {report_time} | {venue.capitalize()} | {stats['state']} | "
                f"tracked IDs: {len(self.identifiers(venue))} | "
                f"connections: {stats['connections']} | messages: {stats['messages']} | "
                f"JSON received: {stats['received_bytes'] / 1024:.1f} KiB | "
                f"book updates: {stats['updates']} (+{count} in {elapsed:.1f}s) | "
                f"last book update: {age} | last health check: {health}"
            )
            sample = stats.get("last_record")
            if sample:
                lines.append(self.data_line(venue, sample))
            stats["previous_updates"] = stats["updates"]
        return "\n".join(lines)

    def data_line(self, venue, sample):
        identifier = str(sample["contract_id"])
        fields = [f"{venue}_contract_id"]
        if venue == "polymarket":
            fields.append("polymarket_no_token_id")
        pair = {}
        for saved in self.pairs.values():
            if any(identifier == str(saved.get(field)) for field in fields):
                pair = saved
                break
        title = pair.get(f"{venue}_title") or pair.get("kalshi_title") or "Contract"
        values = {
            key: sample.get(key)
            for key in ("contract_id", "bid", "bid_size", "ask", "ask_size")
        }
        if venue == "kalshi":
            values.update(
                no_ask=sample.get("no_ask"), no_ask_size=sample.get("no_ask_size")
            )
        elif pair:
            values["outcome"] = (
                "NO" if identifier == str(pair.get("polymarket_no_token_id")) else "YES"
            )
        return (
            f"[WEB SOCKET DATA] {venue.capitalize()} | received {log_time(sample['fetched_at'])} | "
            f"{title} | prices in dollars: {json.dumps(values)}"
        )

    async def report_status(self):
        previous = time.monotonic()
        while True:
            now = time.monotonic()
            self.refresh_health()
            text = self.status_lines(now - previous)
            print(text, flush=True)
            # Keep just the latest status and data sample visible above the worker log.
            path = self.config.data_dir / "websocket_status.txt"
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix(".tmp")
            temporary.write_text(text)
            temporary.replace(path)
            previous = now
            await asyncio.sleep(WEBSOCKET_STATUS_SECONDS)

    def publish(self, pair, source):
        if self.delivery_errors:
            raise RuntimeError("Kafka could not deliver WebSocket updates")
        payload = tracker_record(pair, self.cache, source)
        self.producer.produce(
            self.config.output_topic,
            key=pair["match_id"],
            value=json.dumps(payload, default=json_default),
            on_delivery=self.delivered,
        )
        self.producer.poll(0)

    def apply(self, records, source):
        """A token can belong to several pairs; update every affected pair."""
        changed = set()
        for record in records:
            if source in ("kalshi", "polymarket"):
                record = {
                    **record,
                    "stream_connected": True,
                    "stream_checked_at": datetime.now(timezone.utc),
                }
            key = (record["exchange"], str(record["contract_id"]))
            if key[1] in self.identifiers(key[0]) and merge_quote(self.cache, record):
                changed.add(key)
        for pair in self.pairs.values():
            keys = {
                ("kalshi", str(pair["kalshi_contract_id"])),
                ("polymarket", str(pair["polymarket_contract_id"])),
                ("polymarket", str(pair.get("polymarket_no_token_id"))),
            }
            if keys & changed:
                self.publish(pair, source)

    def invalidate(self, venue):
        """A disconnected socket must not leave an actionable old price behind."""
        self.apply(
            [
                {
                    **empty_quote(
                        venue,
                        identifier,
                        "WebSocket disconnected; waiting for snapshot",
                    ),
                    "stream_connected": False,
                    "stream_checked_at": datetime.now(timezone.utc),
                }
                for identifier in self.identifiers(venue)
            ],
            venue + "_disconnected",
        )
        getattr(self.books, venue).clear()

    def refresh_health(self):
        """Republish unchanged books only after real traffic or a confirmed pong."""
        for venue, stats in self.activity.items():
            proof = stats.get("last_health")
            if stats["state"] != "connected" or proof is None:
                continue
            age = time.monotonic() - proof
            if age > 25:
                continue
            checked_at = datetime.now(timezone.utc) - timedelta(seconds=age)
            records = []
            for identifier in getattr(self.books, venue):
                quote = self.cache.get((venue, identifier))
                if quote and not quote.get("error"):
                    records.append(
                        {
                            **quote,
                            "stream_connected": True,
                            "stream_checked_at": checked_at,
                        }
                    )
            self.apply(records, "websocket_health")

    async def keepalive(self, ws, venue):
        while True:
            await asyncio.sleep(10)
            if venue == "polymarket":
                await ws.send("PING")
            # A confirmed pong establishes transport health even on quiet books.
            pong = await ws.ping()
            await asyncio.wait_for(pong, timeout=10)
            self.activity[venue]["last_health"] = time.monotonic()

    async def receive(self, ws, venue, version):
        stats, sequences = self.activity[venue], {}
        while self.version == version:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=1)
            except asyncio.TimeoutError:
                continue
            stats["last_health"] = time.monotonic()
            if raw == "PONG":
                continue
            stats["received_bytes"] += len(
                raw.encode("utf-8") if isinstance(raw, str) else raw
            )
            payload = json.loads(raw)
            for message in payload if isinstance(payload, list) else [payload]:
                stats["messages"] += 1
                if message.get("type") == "error":
                    raise RuntimeError(f"{venue} rejected the WebSocket subscription")
                if venue == "kalshi":
                    sid, seq = message.get("sid"), message.get("seq")
                    if sid is not None and seq is not None:
                        if sid in sequences and seq != sequences[sid] + 1:
                            raise ValueError(
                                "Kalshi sequence gap; requesting a fresh book"
                            )
                        sequences[sid] = seq
                    records = self.books.kalshi_message(message)
                else:
                    records = self.books.polymarket_message(message)
                if records:
                    stats["updates"] += len(records)
                    stats["last_update"] = time.monotonic()
                    stats["last_record"] = dict(records[-1])
                self.apply(records, venue)

    async def watch_matches(self):
        """New matched-markets records extend subscriptions without manual lists."""
        from quotes import get_json, lookup_no_token
        from helpers.market_links import prepare_trade_links

        config = self.config
        consumer = create_consumer(config.broker, config.input_topic, config.group)
        try:
            while True:
                self.producer.poll(0)
                if self.delivery_errors:
                    raise RuntimeError("Kafka could not deliver WebSocket updates")
                message = await asyncio.to_thread(consumer.poll, 1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error().str())
                pair = json.loads(message.value())
                pair = {**self.pairs.get(pair.get("match_id"), {}), **pair}
                # Old records sometimes lack NO token metadata. Resolve it once, not prices.
                if (
                    compatible_outcomes(pair)
                    and not pair.get("polymarket_no_token_id")
                    and pair.get("polymarket_contract_id")
                ):
                    pair["polymarket_no_token_id"] = await asyncio.to_thread(
                        lookup_no_token, str(pair["polymarket_contract_id"])
                    )
                if pair.get("match_id") not in self.pairs and compatible_outcomes(pair):
                    pair = (
                        await asyncio.to_thread(
                            prepare_trade_links, [pair], config.data_dir, get_json
                        )
                    )[0]
                if self.add_pair(pair):
                    save_json(config.data_dir / "tracked_pairs.json", self.pairs)
                await asyncio.to_thread(
                    consumer.commit, message=message, asynchronous=False
                )
        finally:
            consumer.close()

    async def socket(self, venue):
        stats = self.activity[venue]
        identifiers = sorted(self.identifiers(venue))
        if not identifiers:
            stats["state"] = "waiting for contracts"
            await asyncio.sleep(1)
            return
        version = self.version
        headers = (
            {"additional_headers": self.kalshi_headers()} if venue == "kalshi" else {}
        )
        url = KALSHI_WS if venue == "kalshi" else POLY_WS
        stats["state"] = "connecting"
        async with websockets.connect(url, **headers) as ws:
            self.invalidate(venue)
            if venue == "polymarket":
                request = {"type": "market", "assets_ids": identifiers}
            else:
                request = {
                    "id": 1,
                    "cmd": "subscribe",
                    "params": {
                        "channels": ["orderbook_delta"],
                        "market_tickers": identifiers,
                    },
                }
            await ws.send(json.dumps(request))
            stats["state"] = "connected"
            stats["connections"] += 1
            print(
                f"[WEB SOCKET CALL] {venue.capitalize()} connected; "
                f"subscription sent for {len(identifiers)} IDs. "
                "Prices arrive when the exchange sends them; no REST price timer.",
                flush=True,
            )
            tasks = [
                asyncio.create_task(self.receive(ws, venue, version)),
                asyncio.create_task(self.keepalive(ws, venue)),
            ]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            stats["state"] = "updating subscriptions"

    async def reconnect(self, venue):
        delay = 1
        while True:
            started = time.monotonic()
            try:
                await self.socket(venue)
                delay = 1
            except (
                OSError,
                TimeoutError,
                websockets.exceptions.WebSocketException,
                ValueError,
            ) as error:
                self.invalidate(venue)
                if time.monotonic() - started > 60:
                    delay = 1
                self.activity[venue]["state"] = f"reconnecting in {delay}s"
                print(
                    f"[WEB SOCKET CALL] {venue.capitalize()} socket dropped "
                    f"({type(error).__name__}); reconnecting in {delay}s",
                    flush=True,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)

    async def run(self):
        ensure_topics(self.config.broker, [self.config.output_topic], KAFKA_PARTITIONS)
        # Offline discovery can supply IDs even after Kafka retention expires.
        # Resolve their page links once before subscribing; this fetches metadata,
        # not prices. Normal startup has already seeded prices in quotes.py.
        from helpers.market_links import prepare_trade_links
        from quotes import get_json

        prepared = await asyncio.to_thread(
            prepare_trade_links,
            list(self.pairs.values()),
            self.config.data_dir,
            get_json,
        )
        for pair in prepared:
            self.add_pair(pair)
        save_json(self.config.data_dir / "tracked_pairs.json", self.pairs)
        tasks = [
            asyncio.create_task(self.report_status()),
            asyncio.create_task(self.watch_matches()),
            asyncio.create_task(self.reconnect("polymarket")),
            asyncio.create_task(self.reconnect("kalshi")),
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            pending = self.producer.flush(20)
            if pending or self.delivery_errors:
                raise RuntimeError(
                    "Some WebSocket updates could not be delivered to Kafka"
                )
