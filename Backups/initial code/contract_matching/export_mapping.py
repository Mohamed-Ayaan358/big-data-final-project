"""Export verified YES contract pairs as rows for a downstream quote join."""

import argparse
import json
from pathlib import Path


def mapping_rows(pairs):
    rows = []
    seen_contracts = set()
    seen_match_ids = set()
    for pair in pairs:
        if pair["status"] not in {"verified", "rejected", "needs_review"}:
            raise ValueError(f"Unknown review status for {pair['match_id']}")
        if pair["status"] != "verified":
            continue

        match_id = pair["match_id"]
        if match_id in seen_match_ids:
            raise ValueError(f"Match ID appears in multiple verified pairs: {match_id}")
        seen_match_ids.add(match_id)

        for exchange, contract_id in [
            ("kalshi", pair["kalshi_ticker"]),
            ("polymarket", pair["polymarket_token_id"]),
        ]:
            key = (exchange, contract_id)
            if key in seen_contracts:
                raise ValueError(f"Contract appears in multiple verified pairs: {key}")
            seen_contracts.add(key)
            rows.append({
                "exchange": exchange,
                "contract_id": contract_id,
                "outcome": "YES",
                "match_id": match_id,
            })
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reviews", type=Path, help="JSON file of reviewed contract pairs")
    args = parser.parse_args()

    pairs = json.loads(args.reviews.read_text(encoding="utf-8"))
    print(json.dumps(mapping_rows(pairs), indent=2))


if __name__ == "__main__":
    main()
