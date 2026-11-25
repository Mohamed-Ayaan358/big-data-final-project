"""Save exchange category/tag references for later event searches, not prices."""

import json
import re
import time
from datetime import datetime, timezone

from helpers.live_quotes import save_json

KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_API = "https://gamma-api.polymarket.com"


def section_key(label):
    return re.sub(r"[^\w]+", "-", label.casefold()).strip("-")


def default_sections():
    # Keep existing commands working before the first metadata crawl.
    return [
        dict(
            key=name.lower(),
            label=name,
            kalshi_categories=[name],
            polymarket_tags=[dict(slug=name.lower(), label=name)],
        )
        for name in ("Sports", "Politics")
    ]


def load_sections(data_dir):
    path = data_dir / "sections.json"
    if path.exists():
        return json.loads(path.read_text())["sections"]
    return default_sections()


def shared_sections(data_dir):
    """Only offer search scopes that have references on both exchanges."""
    return [
        section
        for section in load_sections(data_dir)
        if section["kalshi_categories"] and section["polymarket_tags"]
    ]


def resolve_section(name, data_dir):
    if not isinstance(name, str):
        raise ValueError("Choose a saved section")
    if name.casefold() == "all":
        return None
    for section in load_sections(data_dir):
        if name.casefold() in (section["key"], section["label"].casefold()):
            if not section["kalshi_categories"] or not section["polymarket_tags"]:
                raise ValueError("Choose a section with references on both exchanges")
            return section
    raise ValueError("Unknown section; use Find sections first")


def fetch_tags(get_json, page_size=100):
    """Follow offset pagination and fail rather than silently saving a partial crawl."""
    tags = {}
    for page_number in range(5000):
        page = get_json(
            f"{POLYMARKET_API}/tags",
            limit=page_size,
            offset=page_number * page_size,
            order="id",
            ascending="true",
        )
        if not isinstance(page, list):
            raise ValueError("Polymarket tags response must be a list")
        previous = len(tags)
        for tag in page:
            if tag.get("id") is not None and tag.get("label") and tag.get("slug"):
                tags[str(tag["id"])] = dict(
                    id=str(tag["id"]), label=tag["label"], slug=tag["slug"]
                )
        if len(page) < page_size:
            return list(tags.values())
        if len(tags) == previous:
            raise RuntimeError("Polymarket repeated a tags page; catalog unchanged")
        if page_number % 20 == 0:
            print(f"[DISCOVERY] Read {len(tags)} Polymarket tags", flush=True)
        time.sleep(0.1)
    raise RuntimeError("Tag pagination limit reached; catalog unchanged")


def discover_sections(data_dir, get_json):
    """Merge source labels without asserting that their events or rules match."""
    series = get_json(f"{KALSHI_API}/series")["series"]
    tags = fetch_tags(get_json)
    # Only complete successful crawls replace the catalog; retain older references.
    entries = {section["key"]: section for section in load_sections(data_dir)}
    previous_count = len(entries)
    now = datetime.now(timezone.utc).isoformat()

    def entry(label):
        key = section_key(label)
        if not key or key == "all":
            return None
        # Only identical labels (ignoring case) share a search section.
        if key in entries and entries[key]["label"].casefold() != label.casefold():
            import hashlib

            key += "-" + hashlib.sha256(label.encode()).hexdigest()[:8]
        return entries.setdefault(
            key, dict(key=key, label=label, kalshi_categories=[], polymarket_tags=[])
        )

    for category in sorted(
        {item["category"] for item in series if item.get("category")}
    ):
        section = entry(category)
        if section is not None:
            section["kalshi_categories"] = [category]
            section["last_seen_at"] = now
    for tag in tags:
        section = entry(tag["label"])
        if section is None:
            continue
        # Replace older references with the same slug or ID, rather than append duplicates.
        section["polymarket_tags"] = [
            old
            for old in section["polymarket_tags"]
            if old.get("id") != tag["id"] and old["slug"] != tag["slug"]
        ] + [tag]
        section["last_seen_at"] = now
    result = dict(
        updated_at=now,
        sections=sorted(entries.values(), key=lambda s: s["label"].casefold()),
    )
    save_json(data_dir / "sections.json", result)
    print(
        f"[DISCOVERY] Saved {len(entries)} section labels ({len(entries) - previous_count} new) to {data_dir / 'sections.json'}",
        flush=True,
    )
    return result


def section_options(data_dir):
    return [
        dict(
            value=section["key"],
            label=section["label"],
            sources=[
                source
                for source, present in (
                    ("Kalshi", section["kalshi_categories"]),
                    ("Polymarket", section["polymarket_tags"]),
                )
                if present
            ],
        )
        for section in shared_sections(data_dir)
    ] + [dict(value="all", label="All", sources=[])]
