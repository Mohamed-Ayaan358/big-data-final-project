"""Carry exchange section metadata through the pipeline, including older records."""

import json
from functools import lru_cache


def pair_section(pair, event_sections):
    explicit = pair.get("section")
    if isinstance(explicit, str) and explicit.strip() and explicit != "unknown":
        return explicit.strip().casefold()
    return event_sections.get(pair.get("polymarket_event_id"), "unknown")


def section_index(data_dir):
    """Reuse saved API tags; never guess a section from a contract title."""
    files = sorted((data_dir / "events/polymarket").glob("*/part-*.parquet"))
    signature = tuple((str(p), p.stat().st_mtime_ns) for p in files)
    return _read_event_sections(signature)


@lru_cache(maxsize=1)
def _read_event_sections(signature):
    import pyarrow.parquet as pq

    sections = {}
    for filename, modified in sorted(signature, key=lambda item: item[1]):
        rows = pq.read_table(filename, columns=["event_id", "tags"]).to_pylist()
        for row in rows:
            tags = set(row["tags"] or [])
            if "sports" in tags:
                sections[row["event_id"]] = "sports"
            elif "politics" in tags:
                sections[row["event_id"]] = "politics"
    return sections


def saved_pair_sections(data_dir):
    path = data_dir / "tracked_pairs.json"
    pairs = json.loads(path.read_text()) if path.exists() else {}
    index = section_index(data_dir)
    return {key: pair_section(pair, index) for key, pair in pairs.items()}
