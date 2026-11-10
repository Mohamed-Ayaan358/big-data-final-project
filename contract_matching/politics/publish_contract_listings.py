"""Fetch contract listings from both exchanges and publish them to Kafka."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "streaming" / "kafka"))
from replay_market_quotes import create_topic, publish_quotes


KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_API = "https://gamma-api.polymarket.com"


def get_json(url, **params):
    if params:
        url = f"{url}?{urlencode(params)}"
    request = Request(url, headers={"User-Agent": "big-data-final-project/1.0"})
    with urlopen(request, timeout=15) as response:
        return json.load(response)


def kalshi_event_listings(event):
    for market in event.get("markets", []):
        if market["status"] != "active" or market["market_type"] != "binary":
            continue
        ticker = market["ticker"]
        yield {
            "exchange": "kalshi",
            "contract_id": ticker,
            "outcome": "YES",
            "event_title": event["title"],
            "title": market["title"],
            "yes_label": market.get("yes_sub_title"),
            "rules": " ".join(filter(None, (
                market.get("rules_primary"), market.get("rules_secondary"),
            ))),
            "close_time": market.get("close_time"),
            "source_url": f"{KALSHI_API}/markets/{ticker}",
        }


def polymarket_event_listings(event):
    for market in event.get("markets", []):
        if not market.get("acceptingOrders") or market.get("closed"):
            continue
        outcomes = json.loads(market.get("outcomes") or "[]")
        tokens = json.loads(market.get("clobTokenIds") or "[]")
        if len(tokens) != 2 or outcomes != ["Yes", "No"]:
            continue
        yield {
            "exchange": "polymarket",
            "contract_id": tokens[0],
            "outcome": "YES",
            "event_title": event["title"],
            "title": market["question"],
            "yes_label": market.get("groupItemTitle"),
            "rules": market.get("description"),
            "close_time": market.get("endDate"),
            "source_url": f"https://polymarket.com/event/{event['slug']}/{market['slug']}",
        }


def kalshi_listings(limit):
    listings = []
    cursor = ""
    while len(listings) < limit:
        page = get_json(
            f"{KALSHI_API}/events", status="open", limit=200,
            with_nested_markets="true", **({"cursor": cursor} if cursor else {}),
        )
        for event in page["events"]:
            if event["category"] not in {"Politics", "Elections"}:
                continue
            listing = next(kalshi_event_listings(event), None)
            if listing:
                listings.append(listing)
            if len(listings) == limit:
                break
        cursor = page.get("cursor")
        if not cursor:
            break
    return listings


def polymarket_listings(limit):
    tag = get_json(f"{POLYMARKET_API}/tags/slug/politics")
    listings = []
    offset = 0
    while len(listings) < limit:
        events = get_json(
            f"{POLYMARKET_API}/events", tag_id=tag["id"], closed="false",
            active="true", limit=50, offset=offset, order="volume", ascending="false",
        )
        for event in events:
            listing = next(polymarket_event_listings(event), None)
            if listing:
                listings.append(listing)
            if len(listings) == limit:
                break
        if len(events) < 50:
            break
        offset += len(events)
    return listings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--limit", type=int, default=10, help="Listings per exchange in the default politics sample")
    parser.add_argument("--kalshi-event", help="Kalshi event ticker")
    parser.add_argument("--polymarket-event", help="Polymarket event slug")
    parser.add_argument("--event-key", help="Shared event key from event_catalog.json")
    args = parser.parse_args()
    if args.event_key and (args.kalshi_event or args.polymarket_event):
        parser.error("Use --event-key or provide both exchange event IDs")
    if args.event_key:
        catalog_path = Path(__file__).with_name("event_catalog.json")
        catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
        event = catalog.get(args.event_key)
        if event is None:
            parser.error(f"Unknown event key: {args.event_key}")
        args.kalshi_event = event["kalshi_event_ticker"]
        args.polymarket_event = event["polymarket_event_slug"]
    if bool(args.kalshi_event) != bool(args.polymarket_event):
        parser.error("Provide both event IDs for an event-first run")
    if args.limit < 1:
        parser.error("--limit must be positive")

    if args.kalshi_event:
        kalshi_event = get_json(
            f"{KALSHI_API}/events/{args.kalshi_event}", with_nested_markets="true",
        )["event"]
        polymarket_event = get_json(f"{POLYMARKET_API}/events/slug/{args.polymarket_event}")
        kalshi = list(kalshi_event_listings(kalshi_event))
        polymarket = list(polymarket_event_listings(polymarket_event))
        if not kalshi or not polymarket:
            raise RuntimeError("Both events must have active binary contracts")
    else:
        kalshi = kalshi_listings(args.limit)
        polymarket = polymarket_listings(args.limit)
        if len(kalshi) != args.limit or len(polymarket) != args.limit:
            raise RuntimeError(f"Found {len(kalshi)} Kalshi and {len(polymarket)} Polymarket listings")

    timestamp = datetime.now(timezone.utc).isoformat()
    listings = [{**listing, "fetched_at": timestamp} for listing in kalshi + polymarket]
    topic = f"politics-listings-{uuid4().hex[:12]}"
    create_topic(args.broker, topic)
    publish_quotes(args.broker, topic, listings)
    print(topic)


if __name__ == "__main__":
    main()
