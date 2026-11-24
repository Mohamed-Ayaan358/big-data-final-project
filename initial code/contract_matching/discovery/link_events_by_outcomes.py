"""Link parent events using evidence from a saved real contract snapshot."""

import argparse
import json
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path
import re

from match_event_titles import title_words


def label_key(label):
    return "".join(title_words(label or ""))


def link_events(candidates, contracts, sections):
    outcomes = defaultdict(dict)
    for contract in contracts:
        label = label_key(contract.get("yes_label"))
        if label and label not in {"yes", "no", "other", "noneoftheabove"}:
            outcomes[contract["exchange"], contract["event_id"]].setdefault(label, []).append(contract)

    evidence = []
    for pair in candidates:
        ticker = pair["kalshi_event_ticker"]
        slug = pair["polymarket_event_slug"]
        kalshi = outcomes["kalshi", ticker]
        polymarket = outcomes["polymarket", slug]
        shared = sorted(kalshi.keys() & polymarket.keys())
        coverage = len(shared) / max(len(kalshi), len(polymarket), 1)
        # Shared phrases in the actual questions/rules must support the event title.
        title_terms = set(title_words(pair["kalshi_title"])) & set(title_words(pair["polymarket_title"]))
        context_terms = title_terms - {"will", "the", "be", "at", "on", "in", "of", "to", "a"}
        supported = []
        for label in shared:
            if len(kalshi[label]) != 1 or len(polymarket[label]) != 1:
                continue
            left, right = kalshi[label][0], polymarket[label][0]
            left_rule = left.get("rules_primary") or (left.get("rules") or "").split(". ")[0]
            right_question = right["title"]
            common = set(title_words(left_rule)) & set(title_words(right_question))
            if len(common & context_terms) >= 3:
                supported.append(left["yes_label"])
        reason = "eligible"
        if len(shared) < 3:
            reason = "fewer_than_three_shared_outcomes"
        elif coverage < 0.75:
            reason = "low_outcome_coverage"
        elif len(supported) < 3 or len(supported) / len(shared) < 0.75:
            reason = "insufficient_shared_question_context"
        evidence.append({
            **pair,
            "shared_outcomes": len(shared),
            "outcome_coverage": round(coverage, 4),
            "supported_outcomes": supported,
            "decision": reason,
        })

    fields = ("kalshi_event_ticker", "polymarket_event_slug")
    eligible = [row for row in evidence if row["decision"] == "eligible"]
    counts = Counter((field, row[field]) for row in eligible for field in fields)
    for row in eligible:
        ids = {field: row[field] for field in fields}
        if any(counts[field, row[field]] != 1 for field in fields):
            row["decision"] = "multiple_eligible_counterparts"
            continue
        keys = [key for key, entry in sections.items()
                if any(entry.get(field) == value for field, value in ids.items())]
        if any(any(sections[key].get(field) not in (None, value) for field, value in ids.items())
               for key in keys):
            row["decision"] = "conflicting_saved_link"
            continue
        key = next((key for key in keys if all(sections[key].get(f) for f in fields)), None)
        key = key or "event-" + sha256(json.dumps(ids, sort_keys=True).encode()).hexdigest()[:16]
        entry = dict(sections.get(key, {}))
        sources = dict(entry.get("sources", {}))
        for old_key in keys:
            sources.update(sections[old_key].get("sources", {}))
            if old_key != key:
                del sections[old_key]
        sections[key] = {
            **entry, **ids, "title": row["kalshi_title"], "sources": sources,
            "link_method": "contract_outcomes", "link_status": "linked",
            "settlement_status": "unverified",
        }
        row.update(decision="linked", event_key=key)
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("event_report", type=Path)
    parser.add_argument("--contracts", type=Path, required=True)
    parser.add_argument("--sections", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    if len({path.resolve() for path in (args.event_report, args.contracts, args.sections,
                                        args.output, args.report)}) != 5:
        parser.error("Use distinct input and output files")
    candidates = json.loads(args.event_report.read_text())["candidates"]
    snapshot = json.loads(args.contracts.read_text())
    sections = json.loads(args.sections.read_text())
    evidence = link_events(candidates, snapshot["contracts"], sections)
    args.output.write_text(json.dumps(sections, indent=2) + "\n")
    counts = dict(Counter(row["decision"] for row in evidence))
    args.report.write_text(json.dumps({"decisions": counts, "pairs": evidence}, indent=2) + "\n")
    print(counts)


if __name__ == "__main__":
    main()
