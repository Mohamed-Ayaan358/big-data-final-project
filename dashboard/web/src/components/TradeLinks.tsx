type MarketLinks = {
  kalshi_trade_url?: string | null;
  polymarket_trade_url?: string | null;
};

/** The backend validates these exchange links. Opening them does not place an order. */
export function TradeLinks({ row }: { row: MarketLinks }) {
  const links = [["Kalshi", row.kalshi_trade_url], ["Polymarket", row.polymarket_trade_url]].filter(([, url]) => url);
  if (!links.length) return null;
  return (
    <div className="mt-2 flex flex-wrap gap-4 text-[13px]">
      {links.map(([name, url]) => (
        <a key={name} href={url!} target="_blank" rel="noopener noreferrer" className="underline decoration-white/30 underline-offset-4 hover:decoration-white">Open on {name}</a>
      ))}
    </div>
  );
}
