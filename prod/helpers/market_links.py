"""Resolve real exchange market pages without placing or preselecting an order."""

import json
import re
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse

KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"


def kalshi_url(event_id, series_title):
    series = event_id.split("-", 1)[0].lower()
    slug = re.sub(r"[^a-z0-9]+", "-", series_title.lower()).strip("-")
    return f"https://kalshi.com/markets/{quote(series, safe='')}/{quote(slug, safe='')}/{quote(event_id.lower(), safe='')}"


def prepare_trade_links(pairs, data_dir, fetch_json):
    """Cache page links so the dashboard never needs to call exchange APIs."""
    path = data_dir / "market_links.json"
    saved = json.loads(path.read_text()) if path.exists() else {}
    series_titles = {}
    result = []
    for pair in pairs:
        pair = dict(pair)
        links = saved.get(pair["match_id"], {}).copy()
        if not links.get("kalshi_trade_url") and pair.get("kalshi_event_id"):
            series = pair["kalshi_event_id"].split("-", 1)[0]
            try:
                if series not in series_titles:
                    series_titles[series] = fetch_json(
                        f"{KALSHI_API}/series/{quote(series, safe='')}"
                    )["series"]["title"]
                links["kalshi_trade_url"] = kalshi_url(
                    pair["kalshi_event_id"], series_titles[series]
                )
            except (HTTPError, URLError, TimeoutError, ValueError, KeyError) as error:
                print(f"Market link unavailable for {series}: {error}")
        source = pair.get("polymarket_source_url")
        if isinstance(source, str):
            parsed = urlparse(source)
            if (
                parsed.scheme == "https"
                and parsed.hostname == "polymarket.com"
                and parsed.path.startswith("/event/")
            ):
                links["polymarket_trade_url"] = source
        saved[pair["match_id"]] = links
        pair.update(links)
        result.append(pair)
    data_dir.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(saved))
    temporary.replace(path)
    return result


def saved_trade_links(data_dir):
    path = data_dir / "market_links.json"
    return json.loads(path.read_text()) if path.exists() else {}
