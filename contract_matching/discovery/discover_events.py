"""Refresh Sections with event listings from Kalshi and Polymarket."""

import argparse
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from match_event_titles import match_event_titles
from search_polymarket_events import search_events
from publish_contract_listings import KALSHI_API, POLYMARKET_API, get_json


SECTIONS = Path(__file__).with_name("sections.json")
DEFAULT_SEARCH_LIMIT = 100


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


def event_scans(max_pages, include_closed, kalshi_pages=None, polymarket_order=None):
    kalshi_statuses = ("open", "closed", "settled") if include_closed else ("open",)
    for status in kalshi_statuses:
        yield "kalshi", "kalshi_event_ticker", "event_ticker", status, fetch_events(
            f"{KALSHI_API}/events", "cursor", "cursor", kalshi_pages or max_pages, status=status, limit=200,
        )

    ordering = {"order": polymarket_order, "ascending": "false"} if polymarket_order else {}
    polymarket_statuses = ("open", "closed") if include_closed else ("open",)
    for status in polymarket_statuses:
        yield "polymarket", "polymarket_event_slug", "slug", status, fetch_events(
            f"{POLYMARKET_API}/events/keyset", "next_cursor", "after_cursor",
            max_pages, closed=str(status == "closed").lower(), limit=50, **ordering,
        )


def save_events(sections, exchange, id_field, response_field, status, events):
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
            "subtitle": event.get("sub_title") or event.get("subtitle"),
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
    return seen


def refresh_sections(sections, max_pages, include_closed=False, kalshi_pages=None, polymarket_order=None):
    counts = {}
    scans = event_scans(max_pages, include_closed, kalshi_pages, polymarket_order)
    for exchange, id_field, response_field, status, events in scans:
        seen = save_events(sections, exchange, id_field, response_field, status, events)
        counts.setdefault(f"{exchange} {status}", set()).update(seen)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-pages", type=int, default=2, help="Pages to fetch per exchange and status")
    parser.add_argument("--include-closed", action="store_true", help="Also scan closed and settled events")
    parser.add_argument("--output", type=Path, default=SECTIONS)
    parser.add_argument("--from-sections", type=Path, help="Replay saved API listings without fetching again")
    parser.add_argument("--report", type=Path, help="Save event candidates to JSON")
    parser.add_argument("--search-limit", type=int, default=None,
                        help=f"Search Gamma for this many open Kalshi events (live default: {DEFAULT_SEARCH_LIMIT}, 0 disables)")
    parser.add_argument("--polymarket-first", action="store_true",
                        help="Search the local Kalshi index from Polymarket listings")
    parser.add_argument("--kalshi-pages", type=int,
                        help="Override the number of Kalshi pages per status")
    parser.add_argument("--polymarket-order", choices=["volume", "volume24hr"],
                        help="Scan Polymarket events by descending trading volume")
    args = parser.parse_args()
    if args.kalshi_pages is not None and args.kalshi_pages < 1:
        parser.error("--kalshi-pages must be positive")
    if args.kalshi_pages is None and args.polymarket_first:
        args.kalshi_pages = max(10, args.max_pages)
    if args.search_limit is None:
        args.search_limit = 0 if args.from_sections or args.polymarket_first else DEFAULT_SEARCH_LIMIT
    if args.search_limit < 0:
        parser.error("--search-limit must be nonnegative")
    if args.report and args.report.resolve() == args.output.resolve():
        parser.error("--report and --output must be different files")
    if args.max_pages < 1:
        parser.error("--max-pages must be positive")

    source = args.from_sections or (args.output if args.output.exists() else SECTIONS)
    sections = json.loads(source.read_text(encoding="utf-8"))
    counts = {} if args.from_sections else refresh_sections(
        sections, args.max_pages, args.include_closed, args.kalshi_pages, args.polymarket_order,
    )
    searches = []
    request_count = 0
    if args.search_limit:
        searches, events, request_count = search_events(sections, args.search_limit)
        save_events(sections, "polymarket", "polymarket_event_slug", "slug", "open", events)
    candidates, links = match_event_titles(sections, polymarket_first=args.polymarket_first)
    if args.report:
        linked_pairs = {
            (entry["kalshi_event_ticker"], entry["polymarket_event_slug"])
            for entry in sections.values() if entry.get("link_status") == "linked"
        }
        for candidate in candidates:
            pair = (candidate["kalshi_event_ticker"], candidate["polymarket_event_slug"])
            candidate["status"] = "linked" if pair in linked_pairs else "unlinked"
        for search in searches:
            ticker = search["kalshi_event_ticker"]
            search["retrieved_linked_counterpart"] = any(
                (ticker, slug) in linked_pairs for slug in search["retrieved_slugs"]
            )
        report = {
            "local_search_direction": "polymarket_to_kalshi" if args.polymarket_first else "kalshi_to_polymarket",
            "listing_counts": {
                exchange: sum(exchange in entry.get("sources", {}) for entry in sections.values())
                for exchange in ("kalshi", "polymarket")
            },
            "search_requests": request_count,
            "events_searched": len(searches),
            "events_with_search_results": sum(bool(row["retrieved_slugs"]) for row in searches),
            "failed_search_requests": sum(len(row["errors"]) for row in searches),
            "searches": searches,
            "candidate_pairs": len(candidates),
            "unlinked_candidates": sum(pair["status"] == "unlinked" for pair in candidates),
            "automatic_links": links,
            "candidates": candidates,
        }
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    # Publish the refreshed file only after both API scans finish.
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.output.parent, delete=False) as file:
        json.dump(sections, file, indent=2, ensure_ascii=False)
        file.write("\n")
    Path(file.name).replace(args.output)
    for scan, count in counts.items():
        print(f"{scan}: {len(count)} events")
    print(f"Found {len(candidates)} event candidates and {links} automatic links.")
    print(f"Saved {len(sections)} entries to {args.output}")


if __name__ == "__main__":
    main()
