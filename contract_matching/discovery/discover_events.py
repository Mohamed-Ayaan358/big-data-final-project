"""Refresh Sections with event listings from Kalshi and Polymarket."""

import argparse
import json
import re
from collections import defaultdict
from itertools import chain
from pathlib import Path
from tempfile import NamedTemporaryFile

from match_event_titles import match_event_titles
from search_polymarket_events import search_events
from publish_contract_listings import KALSHI_API, POLYMARKET_API, get_json


SECTIONS = Path(__file__).with_name("sections.json")
EVENT_FAMILIES = (
    (
        "KXNBA", "nba", "Sports", "Basketball", "nba-championship-{year}",
        r"(20\d{2}) pro basketball champion",
        r"nba: (20\d{2}) champion",
    ),
    (
        "KXPRESPERSON", "us-presidential-election", "Politics", "U.S. elections",
        "us-president-{year}-general",
        r"(20\d{2}) u\.s\. presidential election winner\??",
        r"presidential election winner (20\d{2})",
    ),
)
ID_FIELDS = {
    "kalshi": "kalshi_event_ticker",
    "polymarket": "polymarket_event_slug",
}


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


def supported_event_scans(max_pages):
    for series, tag, *_ in EVENT_FAMILIES:
        yield "kalshi", "kalshi_event_ticker", "event_ticker", "open", fetch_events(
            f"{KALSHI_API}/events", "cursor", "cursor", max_pages,
            status="open", limit=200, series_ticker=series,
        )
        tag_id = get_json(f"{POLYMARKET_API}/tags/slug/{tag}")["id"]
        yield "polymarket", "polymarket_event_slug", "slug", "open", fetch_events(
            f"{POLYMARKET_API}/events/keyset", "next_cursor", "after_cursor", max_pages,
            closed="false", limit=50, tag_id=tag_id, order="volume", ascending="false",
        )


def event_identity(exchange, source):
    title = source["title"].strip().lower()
    tags = {tag["slug"] for tag in source.get("tags", [])}
    for series, tag, section, subsection, key, kalshi_title, polymarket_title in EVENT_FAMILIES:
        if exchange == "kalshi":
            match = re.fullmatch(kalshi_title, title) if source.get("series_ticker") == series else None
        else:
            match = re.fullmatch(polymarket_title, title) if tag in tags else None
        if match:
            return key.format(year=match[1]), section, subsection
    return None


def link_events(sections):
    groups = defaultdict(lambda: defaultdict(dict))
    for entry_key, entry in sections.items():
        if entry.get("link_method") == "api_metadata":
            entry["link_status"] = "unresolved"
        for exchange, source in entry.get("sources", {}).items():
            identity = event_identity(exchange, source)
            if identity:
                event_id = entry[ID_FIELDS[exchange]]
                groups[identity][exchange][event_id] = entry_key

    linked = 0
    for (event_key, section, subsection), matches in groups.items():
        existing = sections.get(event_key)
        if any(len(matches[exchange]) != 1 for exchange in ID_FIELDS):
            if existing and existing.get("link_method") == "api_metadata":
                existing["link_status"] = "ambiguous"
            continue

        event_ids = {field: next(iter(matches[exchange])) for exchange, field in ID_FIELDS.items()}
        entry_keys = {exchange: next(iter(matches[exchange].values())) for exchange in ID_FIELDS}
        if existing and any(existing.get(field) not in (None, value) for field, value in event_ids.items()):
            if existing.get("link_method") == "api_metadata":
                existing["link_status"] = "ambiguous"
            continue
        if any(key != event_key and all(sections[key].get(field) for field in ID_FIELDS.values())
               for key in entry_keys.values()):
            continue

        sources = {exchange: sections[key]["sources"][exchange] for exchange, key in entry_keys.items()}
        sections[event_key] = {
            "title": sources["kalshi"]["title"],
            "section": section,
            "subsection": subsection,
            **(existing or {}),
            **event_ids,
            "sources": sources,
            "link_method": "api_metadata",
            "link_status": "linked",
        }
        for exchange, key in entry_keys.items():
            if key == f"{exchange}:{event_ids[ID_FIELDS[exchange]]}":
                del sections[key]
        linked += 1
    return linked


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


def refresh_sections(sections, max_pages, include_closed=False):
    counts = {}
    scans = chain(supported_event_scans(max_pages), event_scans(max_pages, include_closed))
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
    parser.add_argument("--report", type=Path, help="Save section-filtered event candidates to JSON")
    parser.add_argument("--search-limit", type=int, default=0,
                        help="Search Polymarket for up to this many open Kalshi events")
    args = parser.parse_args()
    if args.search_limit < 0:
        parser.error("--search-limit must be nonnegative")
    if args.report and args.report.resolve() == args.output.resolve():
        parser.error("--report and --output must be different files")
    if args.max_pages < 1:
        parser.error("--max-pages must be positive")

    source = args.from_sections or (args.output if args.output.exists() else SECTIONS)
    sections = json.loads(source.read_text(encoding="utf-8"))
    counts = {} if args.from_sections else refresh_sections(sections, args.max_pages, args.include_closed)
    searches = []
    request_count = 0
    if args.search_limit:
        searches, events, request_count = search_events(sections, args.search_limit)
        save_events(sections, "polymarket", "polymarket_event_slug", "slug", "open", events)
    linked = link_events(sections)
    candidates, exact_links = match_event_titles(sections)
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
            "search_requests": request_count,
            "events_searched": len(searches),
            "events_with_search_results": sum(bool(row["retrieved_slugs"]) for row in searches),
            "failed_search_requests": sum(len(row["errors"]) for row in searches),
            "searches": searches,
            "candidate_pairs": len(candidates),
            "unlinked_candidates": sum(pair["status"] == "unlinked" for pair in candidates),
            "links_from_family_rules": linked,
            "links_from_exact_titles": exact_links,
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
    print(f"Linked {linked} shared events using API metadata.")
    print(f"Found {len(candidates)} section-filtered candidates and {exact_links} exact-title links.")
    print(f"Saved {len(sections)} entries to {args.output}")


if __name__ == "__main__":
    main()
