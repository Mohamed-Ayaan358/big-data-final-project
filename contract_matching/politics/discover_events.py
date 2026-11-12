"""Refresh Sections with event listings from Kalshi and Polymarket."""

import argparse
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from publish_contract_listings import KALSHI_API, POLYMARKET_API, get_json


SECTIONS = Path(__file__).with_name("sections.json")


def fetch_events(url, cursor_field, cursor_param, max_pages, **filters):
    cursor = None
    seen_cursors = set()
    for _ in range(max_pages):
        params = dict(filters)
        if cursor:
            params[cursor_param] = cursor
        page = get_json(url, **params)
        yield from page["events"]
        cursor = page.get(cursor_field)
        if not cursor:
            break
        if cursor in seen_cursors:
            raise RuntimeError(f"Repeated pagination cursor from {url}")
        seen_cursors.add(cursor)


def event_scans(max_pages, include_closed):
    kalshi_statuses = ("open", "closed", "settled") if include_closed else ("open",)
    for status in kalshi_statuses:
        yield "kalshi", "kalshi_event_ticker", "event_ticker", status, fetch_events(
            f"{KALSHI_API}/events", "cursor", "cursor", max_pages, status=status, limit=200,
        )

    polymarket_statuses = ("open", "closed") if include_closed else ("open",)
    for status in polymarket_statuses:
        yield "polymarket", "polymarket_event_slug", "slug", status, fetch_events(
            f"{POLYMARKET_API}/events/keyset", "next_cursor", "after_cursor",
            max_pages, closed=str(status == "closed").lower(), limit=50,
        )


def refresh_sections(sections, max_pages, include_closed=False):
    counts = {}
    for exchange, id_field, response_field, status, events in event_scans(max_pages, include_closed):
        known = {
            entry[id_field]: key for key, entry in sections.items() if entry.get(id_field)
        }
        seen = set()
        for event in events:
            event_id = event[response_field]
            key = known.get(event_id, f"{exchange}:{event_id}")
            entry = sections.setdefault(key, {"title": event["title"], id_field: event_id})
            entry.setdefault("sources", {})[exchange] = {
                "title": event["title"],
                "status": status,
            }
            source = entry["sources"][exchange]
            if exchange == "kalshi":
                source["category"] = event.get("category")
                source["series_ticker"] = event.get("series_ticker")
            else:
                source["tags"] = [
                    {"label": tag["label"], "slug": tag["slug"]}
                    for tag in event.get("tags") or []
                ]
            seen.add(event_id)
        counts[f"{exchange} {status}"] = len(seen)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-pages", type=int, default=2, help="Pages to fetch per exchange and status")
    parser.add_argument("--include-closed", action="store_true", help="Also scan closed and settled events")
    parser.add_argument("--output", type=Path, default=SECTIONS)
    args = parser.parse_args()
    if args.max_pages < 1:
        parser.error("--max-pages must be positive")

    source = args.output if args.output.exists() else SECTIONS
    sections = json.loads(source.read_text(encoding="utf-8"))
    counts = refresh_sections(sections, args.max_pages, args.include_closed)

    # Publish the refreshed file only after both API scans finish.
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.output.parent, delete=False) as file:
        json.dump(sections, file, indent=2, ensure_ascii=False)
        file.write("\n")
    Path(file.name).replace(args.output)
    for scan, count in counts.items():
        print(f"{scan}: {count} events")
    print(f"Saved {len(sections)} entries to {args.output}")


if __name__ == "__main__":
    main()
