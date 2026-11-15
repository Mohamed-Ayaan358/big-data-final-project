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
from kafka_contract_records import create_topic, publish_contract_records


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
            "rules_primary": market.get("rules_primary"),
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
            "source_url": f"https://gamma-api.polymarket.com/markets/slug/{market['slug']}",
        }


def kalshi_listings(limit, categories):
    listings = []
    cursor = ""
    while len(listings) < limit:
        page = get_json(
            f"{KALSHI_API}/events", status="open", limit=200,
            with_nested_markets="true", **({"cursor": cursor} if cursor else {}),
        )
        for event in page["events"]:
            if event["category"] not in categories:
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


def polymarket_listings(limit, tag_slug):
    tag = get_json(f"{POLYMARKET_API}/tags/slug/{tag_slug}")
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
    parser.add_argument("--limit", type=int, default=10, help="Listings per exchange in a section sample")
    parser.add_argument("--kalshi-event", help="Kalshi event ticker")
    parser.add_argument("--polymarket-event", help="Polymarket event slug")
    parser.add_argument("--sections-file", type=Path, default=Path(__file__).with_name("sections.json"))
    parser.add_argument("--event-key", help="Shared event key from sections.json")
    parser.add_argument("--kalshi-category", action="append", help="Kalshi category, repeatable")
    parser.add_argument("--polymarket-tag", help="Polymarket tag slug")
    args = parser.parse_args()
    if bool(args.kalshi_category) != bool(args.polymarket_tag):
        parser.error("Provide both exchange section filters")
    if args.event_key and (args.kalshi_event or args.polymarket_event):
        parser.error("Use --event-key or provide both exchange event IDs")
    outcome_aliases = {}
    if args.event_key:
        sections = json.loads(args.sections_file.read_text(encoding="utf-8"))
        event = sections.get(args.event_key)
        if event is None:
            parser.error(f"Unknown event key: {args.event_key}")
        if event.get("link_method") in {"api_metadata", "exact_title", "event_signature", "title_similarity"} and event.get("link_status") != "linked":
            parser.error(f"Event key is {event.get('link_status')}: {args.event_key}")
        outcome_aliases = event.get("outcome_aliases", {})
        args.kalshi_event = event.get("kalshi_event_ticker")
        args.polymarket_event = event.get("polymarket_event_slug")
    if args.event_key and not (args.kalshi_event or args.polymarket_event):
        parser.error("This Sections entry has no exchange event ID")
    if not args.event_key and bool(args.kalshi_event) != bool(args.polymarket_event):
        parser.error("Provide both event IDs for an event-first run")
    if (args.kalshi_event or args.polymarket_event) and args.kalshi_category:
        parser.error("Use an event lookup or section filters")
    if args.limit < 1:
        parser.error("--limit must be positive")

    if args.kalshi_event or args.polymarket_event:
        kalshi, polymarket = [], []
        if args.kalshi_event:
            kalshi_event = get_json(
                f"{KALSHI_API}/events/{args.kalshi_event}", with_nested_markets="true",
            )["event"]
            kalshi = list(kalshi_event_listings(kalshi_event))
            if not kalshi:
                raise RuntimeError("The Kalshi event has no active binary contracts")
        if args.polymarket_event:
            polymarket_event = get_json(
                f"{POLYMARKET_API}/events/slug/{args.polymarket_event}",
            )
            polymarket = list(polymarket_event_listings(polymarket_event))
            if not polymarket:
                raise RuntimeError("The Polymarket event has no active binary contracts")
    else:
        kalshi = kalshi_listings(args.limit, args.kalshi_category or ["Politics", "Elections"])
        polymarket = polymarket_listings(args.limit, args.polymarket_tag or "politics")
        if len(kalshi) != args.limit or len(polymarket) != args.limit:
            raise RuntimeError(f"Found {len(kalshi)} Kalshi and {len(polymarket)} Polymarket listings")

    timestamp = datetime.now(timezone.utc).isoformat()
    listings = [
        {
            **listing,
            "event_key": args.event_key,
            "outcome_label": outcome_aliases.get(listing["yes_label"], listing["yes_label"]),
            "fetched_at": timestamp,
        }
        for listing in kalshi + polymarket
    ]
    topic = f"contract-listings-{uuid4().hex[:12]}"
    create_topic(args.broker, topic)
    publish_contract_records(args.broker, topic, listings)
    print(topic)


if __name__ == "__main__":
    main()
