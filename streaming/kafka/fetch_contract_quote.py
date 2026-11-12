"""Convert a Kalshi market or Polymarket order book into a Kafka quote."""

import argparse
import json
from datetime import datetime, timezone
from decimal import Decimal
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


def kalshi_quote(payload, outcome):
    market = payload["market"]
    side = outcome.lower()
    bid = market.get(f"{side}_bid_dollars")
    ask = market.get(f"{side}_ask_dollars")
    bid_size = market.get(f"{side}_bid_size_fp")
    ask_size = market.get(f"{side}_ask_size_fp")
    if bid_size is not None and Decimal(bid_size) == 0:
        bid = None
    if ask_size is not None and Decimal(ask_size) == 0:
        ask = None
    return {
        "contract_id": market["ticker"],
        "best_bid": bid or None,
        "best_ask": ask or None,
        # Market metadata updates do not establish when the quote changed.
        "exchange_timestamp": None,
    }


def polymarket_quote(book):
    bids = [Decimal(level["price"]) for level in book["bids"]]
    asks = [Decimal(level["price"]) for level in book["asks"]]
    timestamp = book.get("timestamp")
    return {
        "contract_id": book["asset_id"],
        "best_bid": str(max(bids)) if bids else None,
        "best_ask": str(min(asks)) if asks else None,
        "exchange_timestamp": (
            datetime.fromtimestamp(int(timestamp) / 1000, timezone.utc).isoformat()
            if timestamp else None
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exchange", choices=["kalshi", "polymarket"])
    parser.add_argument("contract_id", help="Kalshi ticker or Polymarket outcome token ID")
    parser.add_argument("--outcome", required=True, choices=["YES", "NO"])
    parser.add_argument("--broker", help="Publish to Kafka at this address")
    parser.add_argument("--topic", default="market-quotes")
    args = parser.parse_args()

    if args.exchange == "kalshi":
        ticker = quote(args.contract_id, safe="")
        url = f"https://external-api.kalshi.com/trade-api/v2/markets/{ticker}"
    else:
        query = urlencode({"token_id": args.contract_id})
        url = f"https://clob.polymarket.com/book?{query}"

    request = Request(url, headers={
        "Accept": "application/json",
        "User-Agent": "big-data-final-project/1.0",
    })
    with urlopen(request, timeout=10) as response:
        payload = json.load(response)

    fields = (
        kalshi_quote(payload, args.outcome)
        if args.exchange == "kalshi" else polymarket_quote(payload)
    )
    market_quote = {
        "exchange": args.exchange,
        "outcome": args.outcome,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        **fields,
    }

    if args.broker:
        from kafka_contract_records import publish_contract_records

        publish_contract_records(args.broker, args.topic, [market_quote])

    print(json.dumps(market_quote, indent=2))


if __name__ == "__main__":
    main()
