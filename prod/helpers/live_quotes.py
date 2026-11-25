"""Normalize order books and preserve each outcome's price and timestamp."""

import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from helpers.kafka import json_default
from helpers.matching import compatible_outcomes

STREAM_HEALTH_SECONDS = 45


def quote_check_time(quote):
    """Health confirmation is separate from the last price change."""
    return timestamp(quote.get("stream_checked_at") or quote["fetched_at"])


def quote_is_current(quote, now):
    if quote.get("stream_connected") is not None:
        return (
            quote.get("stream_connected") is True
            and quote.get("stream_checked_at") is not None
            and not quote.get("error")
            and 0
            <= (now - quote_check_time(quote)).total_seconds()
            <= STREAM_HEALTH_SECONDS
        )
    age = (now - timestamp(quote["fetched_at"])).total_seconds()
    book_time = quote.get("exchange_timestamp")
    return (
        not quote.get("error")
        and 0 <= age <= 120
        and (
            book_time is None
            or 0 <= (now - timestamp(book_time)).total_seconds() <= 120
        )
    )


def timestamp(value=None):
    if isinstance(value, datetime):
        result = value
    elif value is None:
        return datetime.now(timezone.utc)
    elif isinstance(value, (int, float)) or str(value).replace(".", "", 1).isdigit():
        number = float(value)
        result = datetime.fromtimestamp(
            number / 1000 if number > 1e11 else number, timezone.utc
        )
    else:
        result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return result if result.tzinfo else result.replace(tzinfo=timezone.utc)


def save_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, default=json_default))
    temporary.replace(path)


def load_pairs(data_dir, section="all"):
    path = Path(data_dir) / "tracked_pairs.json"
    pairs = json.loads(path.read_text()) if path.exists() else {}
    return {
        key: pair
        for key, pair in pairs.items()
        if compatible_outcomes(pair)
        and pair.get("tracking_status") != "closed"
        and (section == "all" or pair.get("section") == section)
    }


def load_seed(data_dir):
    path = Path(data_dir) / "quote_cache.json"
    records = json.loads(path.read_text()) if path.exists() else []
    cache = {}
    for record in records:
        merge_quote(cache, record)
    return cache


def merge_quote(cache, record):
    """Reject old replays without resetting another token's timestamp."""
    record = dict(record)
    record["contract_id"] = str(record["contract_id"])
    record["fetched_at"] = timestamp(record["fetched_at"])
    if record.get("exchange_timestamp") is not None:
        record["exchange_timestamp"] = timestamp(record["exchange_timestamp"])
    if record.get("stream_checked_at") is not None:
        record["stream_checked_at"] = timestamp(record["stream_checked_at"])
    key = (record["exchange"], record["contract_id"])
    previous = cache.get(key)
    if previous and (
        quote_check_time(previous) > quote_check_time(record) or previous == record
    ):
        return False
    cache[key] = record
    return True


def empty_quote(exchange, contract_id, error=None):
    return dict(
        exchange=exchange,
        contract_id=str(contract_id),
        bid=None,
        ask=None,
        bid_size=None,
        ask_size=None,
        no_ask=None,
        no_ask_size=None,
        exchange_timestamp=None,
        fetched_at=timestamp(),
        error=error,
    )


def levels(entries):
    result = {}
    for entry in entries:
        price, size = (
            (entry["price"], entry["size"]) if isinstance(entry, dict) else entry
        )
        price, size = Decimal(str(price)), Decimal(str(size))
        if (
            not price.is_finite()
            or not size.is_finite()
            or not 0 <= price <= 1
            or size < 0
        ):
            raise ValueError("Invalid order-book level")
        if size:
            result[price] = size
    return result


def best(book, maximum):
    if not book:
        return None, None
    price = (max if maximum else min)(book)
    return float(price), float(book[price])


class OrderBooks:
    def __init__(self):
        self.polymarket = {}
        self.kalshi = {}

    def polymarket_message(self, message):
        """YES and NO are independent assets; an empty book clears its old quote."""
        kind = message.get("event_type", message.get("type"))
        data = message.get("payload", message)
        changed = []
        if kind == "book":
            token = str(data.get("asset_id", data.get("assetId")))
            self.polymarket[token] = {
                "bids": levels(data.get("bids", [])),
                "asks": levels(data.get("asks", [])),
            }
            changed.append(token)
        elif kind == "price_change":
            for change in data.get("price_changes", data.get("priceChanges", [])):
                token = str(change.get("asset_id", change.get("assetId")))
                if token not in self.polymarket:
                    continue  # Wait for the initial snapshot before applying deltas.
                if change["side"].upper() not in ("BUY", "SELL"):
                    raise ValueError("Invalid Polymarket book side")
                side = "bids" if change["side"].upper() == "BUY" else "asks"
                price = Decimal(str(change["price"]))
                size = Decimal(str(change["size"]))
                levels([[price, size]])  # Apply the same validation as snapshots.
                if size:
                    self.polymarket[token][side][price] = size
                else:
                    self.polymarket[token][side].pop(price, None)
                changed.append(token)
        result = []
        for token in dict.fromkeys(changed):
            book = self.polymarket[token]
            row = empty_quote("polymarket", token)
            row["bid"], row["bid_size"] = best(book["bids"], True)
            row["ask"], row["ask_size"] = best(book["asks"], False)
            row["exchange_timestamp"] = (
                timestamp(data["timestamp"]) if data.get("timestamp") else None
            )
            result.append(row)
        return result

    def kalshi_message(self, message):
        kind, data = message.get("type"), message.get("msg", {})
        ticker = data.get("market_ticker")
        if not ticker:
            return []
        if kind == "orderbook_snapshot":
            self.kalshi[ticker] = {
                "yes": levels(data.get("yes_dollars_fp", [])),
                "no": levels(data.get("no_dollars_fp", [])),
            }
        elif kind == "orderbook_delta":
            if ticker not in self.kalshi:
                return []
            price = Decimal(str(data["price_dollars"]))
            book = self.kalshi[ticker][data["side"]]
            size = book.get(price, Decimal(0)) + Decimal(str(data["delta_fp"]))
            levels([[price, size]])
            if size:
                book[price] = size
            else:
                book.pop(price, None)
        else:
            return []
        book = self.kalshi[ticker]
        row = empty_quote("kalshi", ticker)
        row["bid"], row["bid_size"] = best(book["yes"], True)
        no_bid, no_bid_size = best(book["no"], True)
        # On Kalshi, an opposite-side bid is the executable ask for this side.
        row["ask"] = (
            float(Decimal(1) - Decimal(str(no_bid))) if no_bid is not None else None
        )
        row["ask_size"] = no_bid_size
        row["no_ask"] = (
            float(Decimal(1) - Decimal(str(row["bid"])))
            if row["bid"] is not None
            else None
        )
        row["no_ask_size"] = row["bid_size"]
        raw_time = data.get("ts_ms", data.get("ts"))
        row["exchange_timestamp"] = (
            timestamp(raw_time) if raw_time is not None else None
        )
        return [row]


def side_snapshot(quote, no=False):
    if not quote:
        return None, None, None
    price = quote.get("no_ask" if no else "ask")
    size = quote.get("no_ask_size" if no else "ask_size")
    return price, size, timestamp(quote["fetched_at"]).timestamp()


def tracker_record(pair, cache, source):
    """A display snapshot plus normalized quotes for the Spark comparison worker."""
    kalshi = cache.get(("kalshi", str(pair["kalshi_contract_id"])))
    yes = cache.get(("polymarket", str(pair["polymarket_contract_id"])))
    no = cache.get(("polymarket", str(pair.get("polymarket_no_token_id"))))
    venues = {}
    for venue, yes_quote, no_quote in [
        ("kalshi", kalshi, kalshi),
        ("polymarket", yes, no),
    ]:
        yp, ys, yt = side_snapshot(yes_quote)
        np, ns, nt = side_snapshot(no_quote, no=venue == "kalshi")
        known_times = [value for value in (yt, nt) if value is not None]
        venues[venue] = dict(
            yes_buy=yp,
            no_buy=np,
            yes_size=ys,
            no_size=ns,
            yes_ts=yt,
            no_ts=nt,
            ts=max(known_times) if known_times else None,
            yes_stream_connected=yes_quote.get("stream_connected")
            if yes_quote
            else None,
            no_stream_connected=no_quote.get("stream_connected") if no_quote else None,
            yes_checked_at=quote_check_time(yes_quote).timestamp()
            if yes_quote
            else None,
            no_checked_at=quote_check_time(no_quote).timestamp() if no_quote else None,
        )
    fields = [
        "match_id",
        "section",
        "status",
        "cosine_similarity",
        "kalshi_contract_id",
        "polymarket_contract_id",
        "polymarket_no_token_id",
        "kalshi_event_id",
        "polymarket_event_id",
        "kalshi_title",
        "polymarket_title",
        "kalshi_yes_label",
        "polymarket_yes_label",
        "kalshi_trade_url",
        "polymarket_trade_url",
    ]
    match = {key: pair.get(key) for key in fields}
    label = pair.get("kalshi_yes_label") or pair.get("kalshi_title") or "Contract"
    return {
        "candidate": f"{str(label)[:175]} [{pair['match_id'][:8]}]",
        "match_id": pair["match_id"],
        "section": pair.get("section", "unknown"),
        **{
            key: pair.get(key)
            for key in (
                "kalshi_title",
                "polymarket_title",
                "kalshi_yes_label",
                "kalshi_contract_id",
                "polymarket_contract_id",
            )
        },
        "source": source,
        "ts": timestamp().timestamp(),
        "match": match,
        "quotes": [quote for quote in (kalshi, yes, no) if quote],
        **venues,
    }
