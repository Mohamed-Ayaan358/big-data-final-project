import type { Comparison, Quote } from "./lib";

const QUOTE_MAX_AGE_MS = 120000;
const CLOCK_TOLERANCE_MS = 5000;

function validPrice(value: number | null): boolean {
  return value != null && Number.isFinite(value) && value >= 0 && value <= 1;
}

function comparisonSpread(row: Comparison): number {
  const spread = row.spread_after_buffer ?? row.gross_spread;
  return spread != null && Number.isFinite(spread) ? spread : -Infinity;
}

/** Display groups: 0 = fresh and usable, 1 = stale, 2 = failed or missing. */
export function comparisonPriority(row: Comparison): number {
  const usable = validPrice(row.buy_yes_ask)
    && validPrice(row.buy_no_ask)
    && Number.isFinite(comparisonSpread(row))
    && row.top_size != null && Number.isFinite(row.top_size) && row.top_size > 0;

  if (row.quote_error || !usable) return 2;
  return row.fresh === true ? 0 : 1;
}

/** Fresh pairs lead, even when a stale pair has a larger recorded spread. */
export function sortComparisons(rows: Comparison[]): Comparison[] {
  return [...rows].sort((first, second) => {
    const priority = comparisonPriority(first) - comparisonPriority(second);
    if (priority !== 0) return priority;

    const firstSpread = comparisonSpread(first);
    const secondSpread = comparisonSpread(second);
    if (firstSpread !== secondSpread) return firstSpread > secondSpread ? -1 : 1;
    return `${first.match_id}:${first.buy_yes_exchange}`.localeCompare(
      `${second.match_id}:${second.buy_yes_exchange}`
    );
  });
}

function quotePriority(row: Quote, now: number): number {
  const usableBid = validPrice(row.bid) && row.bid_size != null && row.bid_size > 0;
  const usableAsk = validPrice(row.ask) && row.ask_size != null && row.ask_size > 0;
  if (row.error || (!usableBid && !usableAsk)) return 2;

  if (row.stream_connected != null) {
    const checked = Date.parse(row.stream_checked_at ?? "");
    const healthAge = now - checked;
    return row.stream_connected === true && Number.isFinite(checked)
      && healthAge >= -CLOCK_TOLERANCE_MS && healthAge <= 45000 ? 0 : 1;
  }
  const fetched = Date.parse(row.fetched_at ?? "");
  const age = now - fetched;
  return Number.isFinite(fetched) && age >= -CLOCK_TOLERANCE_MS && age <= QUOTE_MAX_AGE_MS ? 0 : 1;
}

/** Single-venue quotes have no arbitrage spread; order each group by fetch time. */
export function sortQuotes(rows: Quote[], now = Date.now()): Quote[] {
  return [...rows].sort((first, second) => {
    const priority = quotePriority(first, now) - quotePriority(second, now);
    if (priority !== 0) return priority;

    const firstTime = Date.parse(first.fetched_at ?? "");
    const secondTime = Date.parse(second.fetched_at ?? "");
    const firstKnown = Number.isFinite(firstTime) ? firstTime : -Infinity;
    const secondKnown = Number.isFinite(secondTime) ? secondTime : -Infinity;
    if (firstKnown !== secondKnown) return firstKnown > secondKnown ? -1 : 1;
    return `${first.exchange}:${first.contract_id}`.localeCompare(
      `${second.exchange}:${second.contract_id}`
    );
  });
}
