"""Retrieve Polymarket candidates using real Kalshi event titles."""

from urllib.error import HTTPError, URLError
from time import sleep

from match_event_titles import STOP_WORDS, title_words
from publish_contract_listings import POLYMARKET_API, get_json


def search_queries(source):
    title = source["title"].strip()
    words = [word for word in title_words(title) if word not in STOP_WORDS]
    # Keep names and dates while removing common question words.
    keywords = " ".join(words[:8])
    subtitle = source.get("subtitle") or ""
    dates = [word for word in title_words(subtitle) if word.isdigit() and word not in words]
    if dates:
        keywords = " ".join([keywords, *dates[:2]])
    return dict.fromkeys(query for query in (title, keywords) if query)


def search_events(sections, limit):
    searches = []
    results = {}
    request_count = 0
    cache = {}
    for entry in sections.values():
        kalshi = entry.get("sources", {}).get("kalshi")
        if not kalshi or kalshi["status"] != "open":
            continue
        if len(searches) == limit:
            break

        found = set()
        errors = []
        queries = list(search_queries(kalshi))
        for query in queries:
            if query not in cache:
                for attempt in range(3):
                    sleep(0.25)
                    request_count += 1
                    try:
                        cache[query] = get_json(
                            f"{POLYMARKET_API}/public-search", q=query, limit_per_type=10,
                        )
                        break
                    except (HTTPError, URLError, TimeoutError) as error:
                        retryable = not isinstance(error, HTTPError) or error.code in {429, 502, 503, 504}
                        if not retryable or attempt == 2:
                            errors.append({"query": query, "error": str(error)})
                            break
                        retry_after = error.headers.get("Retry-After", "") if isinstance(error, HTTPError) else ""
                        sleep(max(2 ** attempt, int(retry_after)) if retry_after.isdigit() else 2 ** attempt)
            response = cache.get(query, {})
            for event in response.get("events") or []:
                if event.get("slug") and event.get("closed") is False:
                    found.add(event["slug"])
                    results[event["slug"]] = event

        searches.append({
            "kalshi_event_ticker": entry["kalshi_event_ticker"],
            "kalshi_title": kalshi["title"],
            "queries": queries,
            "retrieved_slugs": sorted(found),
            "errors": errors,
        })
    return searches, results.values(), request_count
