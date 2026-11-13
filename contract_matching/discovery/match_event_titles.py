"""Find possible event counterparts across sections without calling either API."""

from collections import Counter, defaultdict
from hashlib import sha256
from math import log, sqrt
import re
import unicodedata


ID_FIELDS = {
    "kalshi": "kalshi_event_ticker",
    "polymarket": "polymarket_event_slug",
}
SECTION_TAGS = {
    "Companies": {"business", "companies", "earnings", "ipos"},
    "Economics": {"economics", "economy", "inflation", "fed"},
    "Elections": {"elections", "politics"},
    "Financials": {"finance", "financials", "crypto"},
    "Politics": {"politics", "geopolitics"},
    "Sports": {"sports"},
    "Science and Technology": {"science", "tech", "technology"},
    "Climate and Weather": {"climate", "weather"},
    "Entertainment": {"entertainment", "pop-culture"},
    "Health": {"health"},
}
STOP_WORDS = {"a", "an", "the", "of", "in", "on", "is", "will", "who", "what", "to"}
YEAR = re.compile(r"20[0-9]{2}")
MIN_SIMILARITY = 0.55
LINK_SIMILARITY = 0.90


def title_words(title):
    return re.findall(r"\d+(?:\.\d+)?|[^\W\d_]+", unicodedata.normalize("NFKC", title).casefold())


def source_rows(sections, exchange):
    for key, entry in sections.items():
        event_id = entry.get(ID_FIELDS[exchange])
        source = entry.get("sources", {}).get(exchange)
        if event_id and source:
            yield key, event_id, source


def match_event_titles(sections, polymarket_first=False):
    rows = {exchange: list(source_rows(sections, exchange)) for exchange in ID_FIELDS}
    titles = {
        (exchange, event_id): title_words(source["title"])
        for exchange, listings in rows.items()
        for _, event_id, source in listings
    }
    terms = {key: set(words) - STOP_WORDS for key, words in titles.items()}
    frequencies = Counter(word for words in terms.values() for word in words)
    weights = {word: (1 + log((1 + len(titles)) / (1 + count))) ** 2
               for word, count in frequencies.items()}
    norms = {key: sqrt(sum(weights[word] for word in words)) for key, words in terms.items()}

    query_exchange, indexed_exchange = (
        ("polymarket", "kalshi") if polymarket_first else ("kalshi", "polymarket")
    )
    index_by_word = defaultdict(list)
    subtitles = {
        (exchange, event_id): set(title_words(source.get("subtitle") or "")) - STOP_WORDS
        for exchange, listings in rows.items()
        for _, event_id, source in listings
    }
    for index, (_, event_id, _) in enumerate(rows[indexed_exchange]):
        for word in terms[indexed_exchange, event_id]:
            index_by_word[word].append(index)

    candidates = []
    for query_row in rows[query_exchange]:
        _, query_id, _ = query_row
        scores = defaultdict(float)
        for word in sorted(terms[query_exchange, query_id]):
            for index in index_by_word[word]:
                scores[index] += weights[word]

        for index, overlap in scores.items():
            indexed_row = rows[indexed_exchange][index]
            kalshi_row, polymarket_row = (
                (indexed_row, query_row) if polymarket_first else (query_row, indexed_row)
            )
            _, kalshi_id, kalshi = kalshi_row
            _, polymarket_id, polymarket = polymarket_row
            section = kalshi.get("category")
            key = "kalshi", kalshi_id
            other = "polymarket", polymarket_id
            if len(terms[key] & terms[other]) < 3:
                continue
            score = overlap / (norms[key] * norms[other])
            if kalshi.get("status") and polymarket.get("status") and (kalshi["status"] == "open") != (polymarket["status"] == "open"):
                continue
            years = {word for word in titles[key] if YEAR.fullmatch(word)}
            other_years = {word for word in titles[other] if YEAR.fullmatch(word)}
            if years and other_years and years != other_years:
                continue

            left_subtitle, right_subtitle = subtitles[key], subtitles[other]
            subtitle_score = None
            if left_subtitle and right_subtitle:
                left_numbers = {word for word in left_subtitle if word[0].isdigit()}
                right_numbers = {word for word in right_subtitle if word[0].isdigit()}
                if left_numbers and right_numbers and left_numbers != right_numbers:
                    continue
                subtitle_score = len(left_subtitle & right_subtitle) / len(left_subtitle | right_subtitle)

            title_score = score
            if subtitle_score is not None:
                score = 0.8 * title_score + 0.2 * subtitle_score
            if score < MIN_SIMILARITY:
                continue
            candidates.append({
                "kalshi_event_ticker": kalshi_id,
                "kalshi_title": kalshi["title"],
                "polymarket_event_slug": polymarket_id,
                "polymarket_title": polymarket["title"],
                "section": section,
                "kalshi_subtitle": kalshi.get("subtitle"),
                "polymarket_subtitle": polymarket.get("subtitle"),
                "title_similarity": round(min(title_score, 1), 4),
                "subtitle_similarity": subtitle_score,
                "similarity": min(score, 1),
            })

    rows_by_id = {
        (exchange, row[1]): row
        for exchange, listings in rows.items()
        for row in listings
    }
    linked = 0
    automatic_methods = {"exact_title", "api_metadata", "event_signature", "title_similarity"}
    for entry in sections.values():
        if entry.get("link_method") in automatic_methods:
            entry["link_status"] = "unresolved"
    # Sections can hold one ID per exchange. Give the highest score first claim.
    candidates.sort(key=lambda pair: (-pair["similarity"], pair["kalshi_event_ticker"],
                                      pair["polymarket_event_slug"]))
    used = set()
    for candidate in candidates:
        if candidate["similarity"] < LINK_SIMILARITY:
            break
        kalshi_id = candidate["kalshi_event_ticker"]
        polymarket_id = candidate["polymarket_event_slug"]
        pair_ids = {("kalshi", kalshi_id), ("polymarket", polymarket_id)}
        if pair_ids & used:
            continue
        kalshi_key, _, kalshi = rows_by_id["kalshi", kalshi_id]
        polymarket_key, _, polymarket = rows_by_id["polymarket", polymarket_id]
        if kalshi_key == polymarket_key and sections[kalshi_key].get("link_method") in automatic_methods:
            entry_key = kalshi_key
        elif all(sum(bool(sections[key].get(field)) for field in ID_FIELDS.values()) == 1
                 for key in (kalshi_key, polymarket_key)):
            entry_key = f"event-{sha256(repr((kalshi_id, polymarket_id)).encode()).hexdigest()[:16]}"
            if entry_key in sections:
                continue
        else:
            continue

        category = kalshi.get("category")
        sections[entry_key] = {
            **sections.get(entry_key, {}),
            "title": kalshi["title"],
            "section": category,
            "kalshi_event_ticker": kalshi_id,
            "polymarket_event_slug": polymarket_id,
            "sources": {"kalshi": kalshi, "polymarket": polymarket},
            "link_method": "title_similarity",
            "similarity": round(candidate["similarity"], 4),
            "link_status": "linked",
        }
        for key in {kalshi_key, polymarket_key} - {entry_key}:
            del sections[key]
        used.update(pair_ids)
        linked += 1

    for candidate in candidates:
        candidate["similarity"] = round(candidate["similarity"], 4)
    return candidates, linked
