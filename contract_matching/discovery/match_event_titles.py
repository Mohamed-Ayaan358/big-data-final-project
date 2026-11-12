"""Find possible event counterparts within shared sections without calling either API."""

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


def title_words(title):
    return re.findall(r"\d+(?:\.\d+)?|[^\W\d_]+", unicodedata.normalize("NFKC", title).casefold())


def source_rows(sections, exchange):
    for key, entry in sections.items():
        event_id = entry.get(ID_FIELDS[exchange])
        source = entry.get("sources", {}).get(exchange)
        if event_id and source:
            yield key, event_id, source


def match_event_titles(sections):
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

    polymarket_by_section_and_word = defaultdict(list)
    subtitles = {
        (exchange, event_id): set(title_words(source.get("subtitle") or "")) - STOP_WORDS
        for exchange, listings in rows.items()
        for _, event_id, source in listings
    }
    for index, (_, event_id, source) in enumerate(rows["polymarket"]):
        tags = {tag["slug"] for tag in source.get("tags", [])}
        for section, section_tags in SECTION_TAGS.items():
            if tags & section_tags:
                for word in terms["polymarket", event_id]:
                    polymarket_by_section_and_word[section, word].append(index)

    candidates = []
    exact = defaultdict(lambda: defaultdict(list))
    for exchange, listings in rows.items():
        for entry_key, event_id, source in listings:
            words = titles[exchange, event_id]
            # Retain signs and punctuation for the automatic check.
            normalized_title = " ".join(unicodedata.normalize("NFKC", source["title"]).casefold().split())
            if len(words) >= 5 and any(YEAR.fullmatch(word) for word in words):
                exact[normalized_title][exchange].append((entry_key, event_id, source))

    for _, kalshi_id, kalshi in rows["kalshi"]:
        key = "kalshi", kalshi_id
        section = kalshi.get("category")
        scores = defaultdict(float)
        for word in sorted(terms[key]):
            for index in polymarket_by_section_and_word[section, word]:
                scores[index] += weights[word]

        for index, overlap in scores.items():
            _, polymarket_id, polymarket = rows["polymarket"][index]
            other = "polymarket", polymarket_id
            score = overlap / (norms[key] * norms[other])
            if len(terms[key] & terms[other]) < 3:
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
                "similarity": round(min(score, 1), 4),
            })

    linked = 0
    for entry in sections.values():
        if entry.get("link_method") == "exact_title":
            entry["link_status"] = "unresolved"
    for title, matches in exact.items():
        if any(len(matches[exchange]) != 1 for exchange in ID_FIELDS):
            continue
        kalshi_key, kalshi_id, kalshi = matches["kalshi"][0]
        polymarket_key, polymarket_id, polymarket = matches["polymarket"][0]
        if kalshi_key == polymarket_key and sections[kalshi_key].get("link_method") == "exact_title":
            entry_key = kalshi_key
        elif all(sum(bool(sections[key].get(field)) for field in ID_FIELDS.values()) == 1
                 for key in (kalshi_key, polymarket_key)):
            entry_key = f"event-{sha256(title.encode()).hexdigest()[:16]}"
            if entry_key in sections:
                continue
        else:
            continue

        left_subtitle = (kalshi.get("subtitle") or "").casefold().split()
        right_subtitle = (polymarket.get("subtitle") or "").casefold().split()
        if left_subtitle and right_subtitle and left_subtitle != right_subtitle:
            continue

        category = kalshi.get("category")
        tags = {tag["slug"] for tag in polymarket.get("tags", [])}
        if not tags.intersection(SECTION_TAGS.get(category, set())):
            continue
        sections[entry_key] = {
            "title": kalshi["title"],
            "section": category,
            "kalshi_event_ticker": kalshi_id,
            "polymarket_event_slug": polymarket_id,
            "sources": {"kalshi": kalshi, "polymarket": polymarket},
            "link_method": "exact_title",
            "link_status": "linked",
        }
        for key in {kalshi_key, polymarket_key} - {entry_key}:
            del sections[key]
        linked += 1

    candidates.sort(key=lambda pair: (-pair["similarity"], pair["kalshi_event_ticker"],
                                      pair["polymarket_event_slug"]))
    return candidates, linked
