// Shared state, formatting and time helpers.

export const $ = (id) => document.getElementById(id);

export function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

/** Rewriting identical text would cost a layout and make screen readers repeat it. */
export function setText(node, text) {
  if (node.textContent !== text) node.textContent = text;
}

export const storage = {
  get(key, fallback) {
    try { return localStorage.getItem(key) ?? fallback; } catch { return fallback; }
  },
  set(key, value) {
    try { localStorage.setItem(key, value); } catch { /* storage is blocked */ }
  },
};

export const state = {
  stocks: [], // [{ symbol, name, sector }], in the order configured on the server
  bySymbol: new Map(),
  quotes: new Map(),
  sparks: new Map(),
  spikes: [],
  statistics: new Map(), // long-term figures per symbol
  alerts: [],
  status: {},
  connected: false,
  roundTrip: null,
  delivery: null, // { feed_ms, delivered, at } for the newest trade
};

export const isCompany = (stock) => stock.sector !== "Index" && stock.sector !== "Crypto";

/* ---------- Formatting ---------- */

const priceFormat = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const compactFormat = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
const integerFormat = new Intl.NumberFormat("en-US");
const eastern = (options) => new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", ...options });
const clockFormat = eastern({ hour: "numeric", minute: "2-digit", second: "2-digit" });
const timeFormat = eastern({ hour: "numeric", minute: "2-digit" });
const dayTimeFormat = eastern({ weekday: "short", hour: "numeric", minute: "2-digit" });
const fullFormat = eastern({ month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
const offsetFormat = eastern({ timeZoneName: "longOffset" });

export const formatPrice = (value) => (value == null ? "–" : priceFormat.format(value));
export const formatCompact = (value) => (value == null ? "–" : compactFormat.format(value));
export const formatInteger = (value) => (value == null ? "–" : integerFormat.format(value));
export const formatClock = (ms) => clockFormat.format(ms);
export const formatTime = (ms) => timeFormat.format(ms);
export const formatDayTime = (ms) => dayTimeFormat.format(ms);
export const formatFull = (ms) => fullFormat.format(ms);
export function formatSigned(value, suffix = "") {
  if (value == null) return "–";
  const rounded = Math.round(value * 100) / 100;
  return `${rounded > 0 ? "+" : rounded < 0 ? "−" : ""}${priceFormat.format(Math.abs(rounded))}${suffix}`;
}
export function formatDelay(ms) {
  if (ms == null) return "–";
  return ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`;
}
export function formatCountdown(ms) {
  const minutes = Math.max(0, Math.ceil(ms / 60000));
  const days = Math.floor(minutes / 1440);
  const hours = Math.floor((minutes % 1440) / 60);
  if (days) return `${days}d ${hours}h`;
  return hours ? `${hours}h ${minutes % 60}m` : `${minutes}m`;
}

export const directionOf = (value) => (value == null ? "" : value >= 0.005 ? "up" : value <= -0.005 ? "down" : "");
export const arrowOf = (value) => (value >= 0.005 ? "▲" : value <= -0.005 ? "▼" : "");

// Reading a computed style makes the browser recalculate the page, far too slow to do for every trade.
const colors = new Map();
/** The value of a color token in the current theme. */
export function css(name) {
  const key = `${document.documentElement.dataset.theme}${name}`;
  if (!colors.has(key)) colors.set(key, getComputedStyle(document.documentElement).getPropertyValue(name).trim());
  return colors.get(key);
}

/* ---------- Exchange time ---------- */

// The chart library has no time zones, so it is given Eastern wall-clock time.
const offsets = new Map();
export function toEastern(seconds) {
  const hour = Math.floor(seconds / 3600);
  let offset = offsets.get(hour);
  if (offset === undefined) {
    const name = offsetFormat.formatToParts(hour * 3.6e6).find((part) => part.type === "timeZoneName").value;
    const match = /GMT([+-])(\d+):(\d+)/.exec(name);
    offset = match ? (match[1] === "-" ? -1 : 1) * (match[2] * 3600 + match[3] * 60) : 0;
    offsets.set(hour, offset);
  }
  return seconds + offset;
}
export const easternDay = (seconds) => Math.floor(toEastern(seconds) / 86400);
export const tradesAroundTheClock = (symbol) => symbol.endsWith("-USD") || symbol.includes("=");
export function isRegularHours(seconds) {
  const minute = Math.floor((toEastern(seconds) % 86400) / 60);
  return minute >= 570 && minute < 960;
}

const axisFormat = (settings) => new Intl.DateTimeFormat("en-US", { timeZone: "UTC", ...settings });
const axisTime = axisFormat({ hour: "numeric", minute: "2-digit" });
/** Axis labels, by the chart library's mark types: year, month, day, time, time with seconds. */
const axisFormats = [
  axisFormat({ year: "numeric" }), axisFormat({ month: "short" }), axisFormat({ month: "short", day: "numeric" }), axisTime, axisTime,
];
export const tickMarkFormatter = (time, type) => axisFormats[type].format(time * 1000);
const dateFormat = axisFormat({ weekday: "short", month: "short", day: "numeric", year: "numeric" });
/** The date of a daily bar, which is stored as midnight UTC. */
export const formatDate = (seconds) => dateFormat.format(seconds * 1000);

/* ---------- Quotes ---------- */

export const percentFrom = (price, base) => (price != null && base ? (price / base - 1) * 100 : null);
export const dayPercent = (quote) => percentFrom(quote?.latest_price, quote?.previous_close);
export const dayChange = (quote) => (quote?.previous_close ? quote.latest_price - quote.previous_close : null);
export const hourPercent = (quote) => percentFrom(quote?.latest_price, quote?.hour_ago_price);
/** Dollars traded today. Yahoo already reports crypto volume in dollars. */
export const dayValue = (quote) =>
  quote ? quote.day_volume * (tradesAroundTheClock(quote.symbol) ? 1 : quote.latest_price) : null;
/** Where the price sits in the day's range, from 0 (low) to 1 (high). */
export function rangePosition(quote) {
  const span = quote ? quote.day_high - quote.day_low : 0;
  return span > 0 ? (quote.latest_price - quote.day_low) / span : null;
}

/** The 52-week range including today, and where the price sits in it from 0 to 1. */
export function yearRange(symbol) {
  const known = state.statistics.get(symbol);
  const quote = state.quotes.get(symbol);
  if (!known || !quote) return null;
  const high = Math.max(known.year_high, quote.day_high);
  const low = Math.min(known.year_low, quote.day_low);
  return { high, low, position: high > low ? (quote.latest_price - low) / (high - low) : 0.5 };
}

/** Applies a trade to its quote and returns how far the price moved. */
export function updateQuote({ symbol, price, volume, time, high = price, low = price, previous_close: previous }) {
  const quote = state.quotes.get(symbol);
  if (!quote || time < quote.latest_timestamp) return 0;
  const movement = price - quote.latest_price;
  if (easternDay(time / 1000) !== easternDay(quote.latest_timestamp / 1000)) {
    Object.assign(quote, { day_open: price, day_high: price, day_low: price, day_volume: 0 });
  }
  if (previous) quote.previous_close = previous;
  quote.latest_price = price;
  quote.latest_timestamp = time;
  quote.day_high = Math.max(quote.day_high, high);
  quote.day_low = Math.min(quote.day_low, low);
  quote.day_volume += volume;
  return movement;
}

/** Takes figures from the database without stepping back behind newer live trades. */
export function mergeQuote(quote) {
  const known = state.quotes.get(quote.symbol);
  if (known && known.latest_timestamp > quote.latest_timestamp) {
    quote.latest_price = known.latest_price;
    quote.latest_timestamp = known.latest_timestamp;
    quote.day_high = Math.max(known.day_high, quote.day_high);
    quote.day_low = Math.min(known.day_low, quote.day_low);
  }
  state.quotes.set(quote.symbol, quote);
}

/* ---------- Small shared pieces ---------- */

/** A small line chart without axes. Call draw() with new values to update it. */
export function sparkline(width, height) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("class", "spark");
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.setAttribute("width", width);
  svg.setAttribute("height", height);
  svg.setAttribute("aria-hidden", "true");
  const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
  svg.append(path);
  const draw = (values) => {
    if (!values || values.length < 2) {
      path.setAttribute("d", "");
      return;
    }
    const low = Math.min(...values);
    const span = Math.max(...values) - low || 1;
    const x = (index) => ((index / (values.length - 1)) * width).toFixed(1);
    const y = (value) => (height - ((value - low) / span) * height).toFixed(1);
    path.setAttribute("d", values.map((value, index) => `${index ? "L" : "M"}${x(index)} ${y(value)}`).join(""));
  };
  return { node: svg, draw };
}

/** A track with a mark showing where a value sits between a low and a high. */
export function rangeMeter() {
  const node = el("span", "range");
  const mark = el("span", "range-mark");
  node.append(mark);
  const set = (position, label) => {
    node.style.visibility = position === null ? "hidden" : "";
    if (position === null) return;
    mark.style.left = `${Math.min(1, Math.max(0, position)) * 100}%`;
    node.title = label;
  };
  return { node, set };
}

/** Text of a percentage change with its arrow, and the class that colors it. */
export function fillPercent(node, percent) {
  setText(node, percent == null ? "–" : `${arrowOf(percent)} ${formatSigned(percent, "%")}`.trim());
  node.classList.toggle("up", directionOf(percent) === "up");
  node.classList.toggle("down", directionOf(percent) === "down");
}

const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
export function flash(node, movement) {
  if (!movement || reducedMotion.matches) return;
  node.animate([{ backgroundColor: css(movement > 0 ? "--up-wash" : "--down-wash") }, { backgroundColor: "transparent" }], {
    duration: 700,
    easing: "ease-out",
  });
}

export function setPressed(group, value) {
  for (const button of group.querySelectorAll("button")) {
    button.setAttribute("aria-pressed", String(button.value === value));
  }
}

export function downloadCsv(name, header, lines) {
  const quoteCell = (value) => (/[",\n]/.test(String(value)) ? `"${String(value).replaceAll('"', '""')}"` : value ?? "");
  const text = [header, ...lines].map((line) => line.map(quoteCell).join(",")).join("\n");
  const anchor = el("a");
  anchor.href = URL.createObjectURL(new Blob([text], { type: "text/csv" }));
  anchor.download = name;
  anchor.click();
  setTimeout(() => URL.revokeObjectURL(anchor.href), 1000);
}

/** Limits a redraw to one per interval, always running once more after the last call. */
export function throttle(action, interval) {
  let timer = 0;
  let last = 0;
  return () => {
    if (timer) return;
    timer = setTimeout(() => {
      timer = 0;
      last = performance.now();
      action();
    }, Math.max(0, interval - (performance.now() - last)));
  };
}

export const openStock = (symbol) => { location.hash = `#/stock/${encodeURIComponent(symbol)}`; };
