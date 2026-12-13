// Price history: loading, live updates and aggregation. There are two kinds:
// one-minute bars for recent days, and one bar per trading day for five years.

import { easternDay, state } from "./core.js";

const FRESH_MS = { minute: 30000, daily: 600000 };
const DAY = 86400;

/** Positions inside a bar, which is the compact array the server sends. */
export const BAR = { time: 0, open: 1, high: 2, low: 3, close: 4, volume: 5 };

const stores = { minute: new Map(), daily: new Map() }; // symbol -> { bars, loadedAt, request }

export const barsOf = (symbol) => stores.minute.get(symbol)?.bars;

/** Finished days, plus the day in progress taken from the live quote. */
export function dailyBarsOf(symbol) {
  const bars = stores.daily.get(symbol)?.bars;
  const quote = state.quotes.get(symbol);
  if (!bars || !quote) return bars;
  const today = easternDay(quote.latest_timestamp / 1000) * DAY;
  if (bars.length && today <= bars.at(-1)[BAR.time]) return bars;
  return [...bars, [today, quote.day_open, quote.day_high, quote.day_low, quote.latest_price, quote.day_volume]];
}

/** Changes whenever the history of a symbol was loaded again. */
export const stamp = (symbol, kind) => stores[kind].get(symbol)?.loadedAt ?? 0;

export function expire() {
  for (const store of Object.values(stores)) for (const entry of store.values()) entry.loadedAt = 0;
}

/** Keeps trades that arrived while the history request was under way. */
function withLiveBars(loaded, known) {
  const last = loaded.at(-1);
  if (!last || !known) return loaded;
  const same = known.findLast((bar) => bar[BAR.time] === last[BAR.time]);
  if (same && same[BAR.volume] > last[BAR.volume]) loaded[loaded.length - 1] = same;
  return loaded.concat(known.filter((bar) => bar[BAR.time] > last[BAR.time]));
}

export function loadBars(symbol, kind = "minute") {
  const entry = stores[kind].get(symbol) ?? { bars: undefined, loadedAt: 0, request: null };
  stores[kind].set(symbol, entry);
  if (entry.request) return entry.request;
  if (entry.bars?.length && Date.now() - entry.loadedAt < FRESH_MS[kind]) return Promise.resolve();
  entry.request = (async () => {
    try {
      const response = await fetch(`/api/${kind === "daily" ? "daily" : "bars"}/${encodeURIComponent(symbol)}`);
      const body = await response.json();
      if (!response.ok) throw new Error(body.detail);
      entry.bars = kind === "daily" ? body.bars : withLiveBars(body.bars, entry.bars);
      entry.loadedAt = Date.now();
    } catch (error) {
      throw new Error(error instanceof TypeError || error instanceof SyntaxError ? "The dashboard server is not responding." : error.message);
    } finally {
      entry.request = null;
    }
  })();
  return entry.request;
}

export function addTrade(symbol, { price, volume, time }) {
  const bars = barsOf(symbol);
  if (!bars) return;
  const minute = Math.floor(time / 60000) * 60;
  const last = bars.at(-1);
  if (!last || minute > last[BAR.time]) {
    bars.push([minute, price, price, price, price, volume]);
    return;
  }
  const bar = bars.findLast((candidate) => candidate[BAR.time] <= minute);
  if (bar?.[BAR.time] !== minute) return;
  bar[BAR.high] = Math.max(bar[BAR.high], price);
  bar[BAR.low] = Math.min(bar[BAR.low], price);
  bar[BAR.volume] += volume;
  if (bar === last) bar[BAR.close] = price;
}

/** Applies an official bar, which corrects the one built from trades. */
export function replaceBar(symbol, { time, open, high, low, price, volume }) {
  const bars = barsOf(symbol);
  if (!bars) return;
  const minute = Math.floor(time / 60000) * 60;
  const bar = [minute, open, high, low, price, volume];
  const position = bars.findLastIndex((candidate) => candidate[BAR.time] <= minute);
  if (bars[position]?.[BAR.time] !== minute) bars.splice(position + 1, 0, bar);
  else if (volume >= bars[position][BAR.volume]) bars[position] = bar;
}

/** When the group of a bar begins. Intervals are minutes, "D" for days or "W" for weeks. */
export function groupStart(time, interval) {
  if (interval === "D") return time;
  // 1 January 1970 was a Thursday, so weeks starting on Monday are three days off.
  if (interval === "W") return (Math.floor((time / DAY + 3) / 7) * 7 - 3) * DAY;
  return Math.floor(time / (interval * 60)) * interval * 60;
}

export function aggregate(bars, interval) {
  const result = [];
  let group = null;
  for (const bar of bars) {
    const time = groupStart(bar[BAR.time], interval);
    if (group?.[BAR.time] !== time) {
      group = [time, ...bar.slice(1)];
      result.push(group);
      continue;
    }
    group[BAR.high] = Math.max(group[BAR.high], bar[BAR.high]);
    group[BAR.low] = Math.min(group[BAR.low], bar[BAR.low]);
    group[BAR.close] = bar[BAR.close];
    group[BAR.volume] += bar[BAR.volume];
  }
  return result;
}

/** The average close of the bars up to and including one, or null when there are too few. */
export function averageAt(bars, index, length) {
  if (index < length - 1) return null;
  return bars.slice(index - length + 1, index + 1).reduce((sum, bar) => sum + bar[BAR.close], 0) / length;
}

const MONTHS = { "1M": 1, "6M": 6, "1Y": 12, "5Y": 60 };

/** When a range ending at the newest bar begins. "1D" and "5D" count trading days. */
export function rangeStart(bars, range) {
  const last = bars.at(-1)?.[BAR.time] ?? 0;
  if (range === "1H") return last - 59 * 60;
  if (MONTHS[range]) {
    const start = new Date(last * 1000);
    start.setUTCMonth(start.getUTCMonth() - MONTHS[range]);
    return start.getTime() / 1000;
  }
  let remaining = range === "1D" ? 1 : 5;
  for (let index = bars.length - 1; index > 0; index -= 1) {
    if (easternDay(bars[index][BAR.time]) === easternDay(bars[index - 1][BAR.time])) continue;
    remaining -= 1;
    if (!remaining) return bars[index][BAR.time];
  }
  return bars[0]?.[BAR.time] ?? 0;
}
