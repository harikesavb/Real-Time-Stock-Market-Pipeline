// Entry point: live connection, navigation, search and theme.

import { alerts } from "./alerts.js";
import { loadBars } from "./bars.js";
import { $, el, formatCountdown, formatDayTime, formatInteger, mergeQuote, openStock, setText, state, storage, updateQuote } from "./core.js";
import { markets } from "./markets.js";
import { pipeline } from "./pipeline.js";
import { screener } from "./screener.js";
import { stock } from "./stock.js";

const PING_MS = 2000;
const SILENCE_MS = 8000;
// Yahoo repeats the last trade when a stream opens. Its age says nothing about the feed's delay.
const REPLAY_MS = 300000;
const views = { markets, stock, screener, pipeline };
let current = null;

/* ---------- Drawing ---------- */

// Trades change the state as they arrive; the screen is updated once per frame.
let moved = new Map();
let frame = 0;
function scheduleDraw(symbol, movement) {
  moved.set(symbol, (moved.get(symbol) ?? 0) + movement);
  frame ||= requestAnimationFrame(() => {
    frame = 0;
    const changes = moved;
    moved = new Map();
    views[current].update(changes);
  });
}

/* ---------- Live connection ---------- */

let socket = null;
let watched = [];
let retryDelay = 500;
let lastMessage = 0;

function send(message) {
  if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify(message));
}

function watch(symbols) {
  watched = symbols;
  send({ watch: symbols });
}

function recordDelivery({ feed_ms, pipeline_ms }) {
  if (feed_ms > REPLAY_MS) return;
  state.delivery = { feed_ms, delivered: pipeline_ms + (state.roundTrip ?? 0) / 2 };
}

const handlers = {
  snapshot(message) {
    const before = state.stocks.map(({ symbol }) => symbol).join();
    state.stocks = message.stocks.map(([symbol, name, sector]) => ({ symbol, name, sector }));
    state.bySymbol = new Map(state.stocks.map((item) => [item.symbol, item]));
    state.quotes = new Map(message.quotes.map((quote) => [quote.symbol, quote]));
    state.sparks = new Map(Object.entries(message.sparks));
    state.spikes = message.spikes;
    state.statistics = new Map(Object.entries(message.statistics));
    stock.reset();
    if (state.stocks.map(({ symbol }) => symbol).join() !== before) {
      markets.reset();
      screener.reset();
    }
    alerts.replace(message.alerts);
    handlers.status(message.status);
    navigate();
  },
  tick(message) {
    recordDelivery(message);
    const movement = updateQuote(message);
    stock.trade(message, movement);
    scheduleDraw(message.symbol, movement);
  },
  ticks(message) {
    recordDelivery(message);
    for (const [index, price, volume, time, high, low, previous_close] of message.items) {
      const { symbol } = state.stocks[index];
      if (watched.includes(symbol)) continue; // already applied trade by trade
      scheduleDraw(symbol, updateQuote({ symbol, price, volume, time, high, low, previous_close }));
    }
  },
  bar: stock.bar,
  quotes(message) {
    for (const quote of message.quotes) {
      const before = state.quotes.get(quote.symbol)?.latest_price ?? quote.latest_price;
      mergeQuote(quote);
      scheduleDraw(quote.symbol, quote.latest_price - before);
    }
  },
  summary(message) {
    for (const [symbol, closes] of Object.entries(message.sparks)) state.sparks.set(symbol, closes);
    state.spikes = message.spikes;
    markets.summaryChanged();
    stock.summaryChanged();
  },
  statistics(message) {
    for (const [symbol, row] of Object.entries(message.statistics)) state.statistics.set(symbol, row);
    stock.statisticsChanged();
  },
  alerts: (message) => alerts.replace(message.alerts),
  alert: (message) => alerts.triggered(message.alert),
  status(message) {
    state.status = message;
    drawMarket();
    drawLink();
    drawLoading();
  },
  pong(message) {
    const sample = performance.now() - message.id;
    state.roundTrip = state.roundTrip === null ? sample : state.roundTrip * 0.7 + sample * 0.3;
    drawLink();
  },
};

function connect() {
  const scheme = location.protocol === "https:" ? "wss" : "ws";
  const connection = new WebSocket(`${scheme}://${location.host}/ws`);
  socket = connection;
  lastMessage = performance.now();
  connection.addEventListener("open", () => {
    state.connected = true;
    send({ ping: performance.now() });
    drawLink();
  });
  connection.addEventListener("message", (event) => {
    lastMessage = performance.now();
    retryDelay = 500;
    const message = JSON.parse(event.data);
    handlers[message.type]?.(message);
  });
  connection.addEventListener("close", () => {
    state.connected = false;
    state.roundTrip = null;
    drawLink();
    setTimeout(connect, retryDelay);
    retryDelay = Math.min(retryDelay * 2, 8000);
  });
}

setInterval(() => {
  // A connection can die without a close event, for example after the computer sleeps.
  if (performance.now() - lastMessage > SILENCE_MS) socket.close();
  else send({ ping: performance.now() });
}, PING_MS);

/* ---------- Header ---------- */

function drawLink() {
  const { feed, kafka } = state.status;
  let [health, text] = ["good", "Live"];
  if (!state.connected) [health, text] = ["bad", "Reconnecting"];
  else if (kafka && !kafka.ok) [health, text] = ["bad", "Kafka is down"];
  else if (feed?.mode === "down") [health, text] = ["bad", "Price feed is down"];
  else if (feed && feed.mode !== "streaming") [health, text] = ["warn", "Price feed is delayed"];
  $("link").className = `link ${health}`;
  setText($("link-text"), text);
  $("link").title = state.roundTrip === null ? "" : `${Math.max(1, Math.round(state.roundTrip))} ms round trip`;
  if (state.stocks.length) views[current].statusChanged?.();
}

function drawMarket() {
  const market = state.status.market;
  if (!market) {
    $("market").className = "market";
    $("market-text").textContent = "Market hours unknown";
    return;
  }
  const opens = formatCountdown(Date.parse(market.next_open) - Date.now());
  const ends = formatCountdown(Date.parse(market.session_ends) - Date.now());
  const [health, text] = {
    regular: ["good", `US market open, closes in ${ends}`],
    pre: ["warn", `Pre-market, opens in ${opens}`],
    post: ["warn", `After hours, ends in ${ends}`],
    closed: ["", `US market closed, opens in ${opens}`],
  }[market.session];
  $("market").className = `market ${health}`;
  $("market").title = `Next open ${formatDayTime(Date.parse(market.next_open))} ET`;
  $("market-text").textContent = text;
}

function drawLoading() {
  const feed = state.status.feed;
  $("loading").hidden = !feed?.loading;
  if (feed?.loading) {
    $("loading").textContent =
      `Loading five days of history: ${formatInteger(feed.loaded)} of ${formatInteger(feed.symbols)} stocks. Live prices already work.`;
  }
}

/* ---------- Navigation ---------- */

function navigate() {
  const [, name, symbol] = location.hash.split("/");
  const next = Object.hasOwn(views, name) ? name : "markets";
  if (current && current !== next) {
    views[current].hide?.();
    scrollTo(0, 0);
  }
  current = next;
  for (const view of Object.keys(views)) $(view).hidden = view !== next;
  for (const link of document.querySelectorAll(".tabs a")) {
    if (link.dataset.view === next) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  document.title = `${next[0].toUpperCase()}${next.slice(1)} | Stock Market Pipeline`;
  if (!state.stocks.length) return; // drawn when the first snapshot arrives
  views[next].show(symbol ? decodeURIComponent(symbol).toUpperCase() : storage.get("symbol", null));
}

/* ---------- Search ---------- */

const search = $("search");
const results = $("search-results");
let matches = [];
let chosen = 0;

function findStocks(text) {
  const wanted = text.trim().toLowerCase();
  if (!wanted) return [];
  const rankOf = ({ symbol, name }) => {
    const ticker = symbol.toLowerCase();
    const company = name.toLowerCase();
    if (ticker === wanted) return 0;
    if (ticker.startsWith(wanted)) return 1;
    if (company.startsWith(wanted)) return 2;
    return ticker.includes(wanted) || company.includes(wanted) ? 3 : null;
  };
  return state.stocks
    .map((item) => ({ ...item, rank: rankOf(item) }))
    .filter(({ rank }) => rank !== null)
    .sort((a, b) => a.rank - b.rank || a.symbol.localeCompare(b.symbol))
    .slice(0, 8);
}

function drawResults() {
  const open = document.activeElement === search && search.value.trim() !== "";
  results.hidden = !open;
  search.setAttribute("aria-expanded", String(open));
  results.replaceChildren(
    ...matches.map((item, index) => {
      const row = el("li");
      row.id = `match-${index}`;
      row.setAttribute("role", "option");
      row.setAttribute("aria-selected", String(index === chosen));
      row.append(el("b", "", item.symbol), el("span", "", item.name), el("span", "muted", item.sector));
      row.addEventListener("pointerdown", (event) => {
        event.preventDefault();
        pick(index);
      });
      return row;
    }),
  );
  if (!matches.length) results.append(el("li", "muted", "No matching stock"));
  if (open && matches.length) {
    search.setAttribute("aria-activedescendant", `match-${chosen}`);
    loadBars(matches[chosen].symbol).catch(() => {}); // ready before Enter is pressed
  } else {
    search.removeAttribute("aria-activedescendant");
  }
}

function pick(index) {
  if (!matches[index]) return;
  openStock(matches[index].symbol);
  search.value = "";
  search.blur();
}

search.addEventListener("input", () => {
  matches = findStocks(search.value);
  chosen = 0;
  drawResults();
});
search.addEventListener("focus", () => {
  matches = findStocks(search.value);
  drawResults();
});
search.addEventListener("blur", drawResults);
search.addEventListener("keydown", (event) => {
  if ((event.key === "ArrowDown" || event.key === "ArrowUp") && matches.length) {
    event.preventDefault();
    chosen = (chosen + (event.key === "ArrowDown" ? 1 : -1) + matches.length) % matches.length;
    drawResults();
  } else if (event.key === "Enter") {
    pick(chosen);
  } else if (event.key === "Escape") {
    search.value = "";
    search.blur();
  }
});
document.addEventListener("keydown", (event) => {
  if (event.key !== "/" || event.ctrlKey || event.metaKey || event.target.closest("input, select")) return;
  event.preventDefault();
  search.focus();
});

/* ---------- Theme ---------- */

function drawThemeButton() {
  $("theme").textContent = document.documentElement.dataset.theme === "dark" ? "Light theme" : "Dark theme";
}
$("theme").addEventListener("click", () => {
  const next = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
  document.documentElement.dataset.theme = next;
  storage.set("theme", next);
  drawThemeButton();
  pipeline.retheme();
  if (current === "stock") stock.retheme();
});

/* ---------- Start ---------- */

markets.init({ showMoment: stock.showMoment });
stock.init({ watch });
alerts.init({ currentSymbol: stock.current, onChange: stock.alertsChanged });
screener.init();
pipeline.init();
drawThemeButton();
navigate();
addEventListener("hashchange", navigate);
setInterval(drawMarket, 15000);
connect();
