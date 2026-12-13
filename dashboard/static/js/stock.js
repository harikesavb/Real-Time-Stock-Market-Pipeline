// Stock: chart, watchlist, figures, similar stocks and live trades for one symbol.

import {
  $, arrowOf, css, dayChange, dayPercent, dayValue, directionOf, downloadCsv, el, fillPercent, flash, formatClock,
  formatCompact, formatDate, formatDayTime, formatFull, formatInteger, formatPrice, formatSigned, hourPercent,
  isRegularHours, openStock, percentFrom, rangeMeter, setPressed, setText, sparkline, state, storage, throttle,
  tickMarkFormatter, toEastern, tradesAroundTheClock, yearRange,
} from "./core.js";
import { alertsFor } from "./alerts.js";
import {
  addTrade, aggregate, averageAt, BAR, barsOf, dailyBarsOf, expire, groupStart, loadBars, rangeStart, replaceBar, stamp,
} from "./bars.js";

const COMPARE_LIMIT = 6;
const TABLE_LIMIT = 1000;
const TAPE_LENGTH = 60;
const AVERAGES = [
  { length: 20, color: "--ma-fast" },
  { length: 50, color: "--ma-slow" },
];
const PEERS = 6;
// The intervals offered for each range, the default first. D is a day and W a week.
const INTERVALS = {
  "1H": ["1", "5"],
  "1D": ["1", "5", "15", "60"],
  "5D": ["5", "1", "15", "60"],
  "1M": ["D"],
  "6M": ["D", "W"],
  "1Y": ["D", "W"],
  "5Y": ["W", "D"],
};

const options = {
  range: storage.get("range", "1D"),
  interval: storage.get("interval", "1"),
  chart: storage.get("chart", "candles"),
  averages: storage.get("averages", "true") === "true",
  extended: storage.get("extended", "true") === "true",
};
if (!INTERVALS[options.range]?.includes(options.interval)) Object.assign(options, { range: "1D", interval: "1" });
const isDaily = () => ["D", "W"].includes(options.interval);
const kind = () => (isDaily() ? "daily" : "minute");
const hasPriceChart = (type = options.chart) => type === "candles" || type === "line";

const tapes = new Map(); // symbol -> newest trades first
const slots = new Map(); // symbol -> color slot, so a stock keeps its color as others come and go
let watchlist = [];
let current = null;
let moment = null; // a minute to point at once its bars are loaded
let onWatch = () => {};

let chart = null;
let layers = {}; // the series on screen
let drawn = []; // the aggregated bars on screen
let pointedAt = null;

const isShown = (symbol) =>
  options.extended || tradesAroundTheClock(symbol) ? () => true : (bar) => isRegularHours(bar[BAR.time]);
const loadedBars = (symbol) => (isDaily() ? dailyBarsOf(symbol) : barsOf(symbol));
const shownBars = (symbol) => (isDaily() ? dailyBarsOf(symbol) ?? [] : (barsOf(symbol) ?? []).filter(isShown(symbol)));

// Daily bars carry a date. Minute bars are shown in Eastern time.
const chartTime = (bar) => (isDaily() ? bar[BAR.time] : toEastern(bar[BAR.time]));
const formatBarTime = (bar) => (isDaily() ? formatDate(bar[BAR.time]) : formatDayTime(bar[BAR.time] * 1000));

/* ---------- Chart ---------- */

// The chart holds Eastern wall-clock time as if it were UTC.
const labelFormat = new Intl.DateTimeFormat("en-US", {
  timeZone: "UTC", weekday: "short", month: "short", day: "numeric", hour: "numeric", minute: "2-digit",
});

function chartOptions() {
  return {
    autoSize: true,
    layout: {
      background: { color: css("--surface") },
      textColor: css("--ink-2"),
      fontFamily: getComputedStyle(document.body).fontFamily,
      fontSize: 12,
      attributionLogo: false, // credited in the page footer
      panes: { separatorColor: css("--line"), separatorHoverColor: css("--hover") },
    },
    grid: { vertLines: { visible: false }, horzLines: { color: css("--line") } },
    crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
    rightPriceScale: { borderVisible: false },
    timeScale: {
      borderColor: css("--line"), timeVisible: !isDaily(), secondsVisible: false, rightOffset: 3, minBarSpacing: 0.2, tickMarkFormatter,
    },
    localization: { timeFormatter: (time) => (isDaily() ? formatDate(time) : labelFormat.format(time * 1000)) },
  };
}

const linePoint = (bar) => ({ time: chartTime(bar), value: bar[BAR.close] });
const volumePoint = (bar) => ({ time: chartTime(bar), value: bar[BAR.volume] });
const candlePoint = (bar) => ({
  time: chartTime(bar), open: bar[BAR.open], high: bar[BAR.high], low: bar[BAR.low], close: bar[BAR.close],
});
const pricePoint = (bar) => (options.chart === "line" ? linePoint(bar) : candlePoint(bar));

function clearChart() {
  chart?.remove();
  chart = null;
  layers = {};
  drawn = [];
  pointedAt = null;
}

function buildPriceChart() {
  const { createChart, CandlestickSeries, LineSeries, HistogramSeries } = LightweightCharts;
  chart = createChart($("chart"), chartOptions());
  layers.price = options.chart === "line"
    ? chart.addSeries(LineSeries, { color: css("--series-1"), lineWidth: 2 })
    : chart.addSeries(CandlestickSeries, {
      upColor: css("--up"), downColor: css("--down"), wickUpColor: css("--up"), wickDownColor: css("--down"), borderVisible: false,
    });
  layers.averages = (options.averages ? AVERAGES : []).map(({ length, color }) => ({
    length,
    line: chart.addSeries(LineSeries, {
      color: css(color), lineWidth: 2, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false,
    }),
  }));
  layers.volume = chart.addSeries(
    HistogramSeries,
    { color: css("--volume"), priceLineVisible: false, lastValueVisible: false, priceFormat: { type: "volume" } },
    1,
  );
  const [pricePane, volumePane] = chart.panes();
  pricePane.setStretchFactor(4);
  volumePane.setStretchFactor(1);
  chart.subscribeCrosshairMove((event) => drawLegend(event.time ?? null));
}

function drawPriceChart() {
  drawn = aggregate(shownBars(current), options.interval);
  layers.price.setData(drawn.map(pricePoint));
  layers.volume.setData(drawn.map(volumePoint));
  for (const { length, line } of layers.averages) {
    let sum = 0;
    const points = [];
    drawn.forEach((bar, index) => {
      sum += bar[BAR.close] - (index >= length ? drawn[index - length][BAR.close] : 0);
      if (index >= length - 1) points.push({ time: chartTime(bar), value: sum / length });
    });
    line.setData(points);
  }
  drawPriceLines();
  drawLegend(pointedAt);
}

/** Level lines: the previous close on short ranges, and alerts that are still waiting. */
function drawPriceLines() {
  if (!layers.price) return;
  for (const line of layers.lines ?? []) layers.price.removePriceLine(line);
  const shared = { lineWidth: 1, lineStyle: LightweightCharts.LineStyle.Dashed };
  const previous = state.quotes.get(current)?.previous_close;
  layers.lines = alertsFor(current).map(({ price }) =>
    layers.price.createPriceLine({ ...shared, price, color: css("--warn"), axisLabelVisible: true, title: "Alert" }));
  if (previous && ["1H", "1D"].includes(options.range)) {
    layers.lines.push(layers.price.createPriceLine({
      ...shared, price: previous, color: css("--ink-2"), axisLabelVisible: false, title: "Previous close",
    }));
  }
}

/** Moves only the newest bar, so a live trade costs the same however long the history is. */
function drawLatest() {
  const bars = loadedBars(current);
  if (!layers.price || !bars?.length) return;
  const start = groupStart(bars.at(-1)[BAR.time], options.interval);
  const longest = isDaily() ? 7 : Number(options.interval); // the most bars one group can hold
  const recent = bars.slice(-longest).filter((bar) => bar[BAR.time] >= start && (isDaily() || isShown(current)(bar)));
  if (!recent.length) return;
  const [bar] = aggregate(recent, options.interval);
  const last = drawn.at(-1);
  if (last?.[BAR.time] === bar[BAR.time]) drawn[drawn.length - 1] = bar;
  else drawn.push(bar);
  layers.price.update(pricePoint(bar));
  layers.volume.update(volumePoint(bar));
  for (const { length, line } of layers.averages) {
    const value = averageAt(drawn, drawn.length - 1, length);
    if (value !== null) line.update({ time: chartTime(bar), value });
  }
  drawLegend(pointedAt);
}

function showRange() {
  const start = rangeStart(drawn, options.range);
  const first = drawn.findIndex((bar) => bar[BAR.time] >= start);
  chart.timeScale().setVisibleLogicalRange({ from: first - 0.5, to: drawn.length + 2 });
}

function showMomentOnChart() {
  const index = drawn.findLastIndex((bar) => bar[BAR.time] <= moment);
  if (index < 0) return;
  chart.timeScale().setVisibleLogicalRange({ from: index - 45, to: index + 45 });
  const bar = drawn[index];
  const target = chart;
  // The crosshair can be placed only after the chart has laid itself out.
  requestAnimationFrame(() => requestAnimationFrame(() => {
    if (chart !== target) return;
    target.setCrosshairPosition(bar[BAR.close], chartTime(bar), layers.price);
    drawLegend(chartTime(bar));
  }));
}

/* ---------- Legend ---------- */

function colorKey(color) {
  const key = el("span", "key");
  key.style.borderColor = `var(${color})`;
  return key;
}

function legendItem(label, value, color) {
  const node = el("span", "", `${label} `);
  if (color) node.prepend(colorKey(color));
  node.append(el("b", "", value));
  return node;
}

function drawLegend(time) {
  pointedAt = time;
  if (options.chart === "compare") {
    drawComparisonLegend();
    return;
  }
  const found = time === null ? -1 : drawn.findLastIndex((bar) => chartTime(bar) === time);
  const index = found === -1 ? drawn.length - 1 : found;
  const bar = drawn[index];
  $("legend").replaceChildren(
    ...(bar
      ? [
        el("span", "", formatBarTime(bar)),
        legendItem("Open", formatPrice(bar[BAR.open])),
        legendItem("High", formatPrice(bar[BAR.high])),
        legendItem("Low", formatPrice(bar[BAR.low])),
        legendItem("Close", formatPrice(bar[BAR.close])),
        legendItem("Volume", formatCompact(bar[BAR.volume])),
        ...(options.averages ? AVERAGES : []).map(({ length, color }) =>
          legendItem(`${length}-bar average`, formatPrice(averageAt(drawn, index, length)), color)),
      ]
      : []),
  );
}

/* ---------- Comparison ---------- */

const compared = () => [current, ...watchlist.filter((symbol) => symbol !== current)].slice(0, COMPARE_LIMIT);

function colorOf(symbol) {
  if (!slots.has(symbol)) {
    const used = new Set(slots.values());
    let slot = 1;
    while (used.has(slot)) slot += 1;
    slots.set(symbol, slot);
  }
  return `--series-${slots.get(symbol)}`;
}

function buildComparison() {
  const symbols = compared();
  for (const symbol of [...slots.keys()]) if (!symbols.includes(symbol)) slots.delete(symbol);
  chart = LightweightCharts.createChart($("chart"), chartOptions());
  layers.compare = new Map(
    symbols.map((symbol) => {
      const line = chart.addSeries(LightweightCharts.LineSeries, {
        color: css(colorOf(symbol)),
        lineWidth: 2,
        title: symbol,
        priceLineVisible: false,
        priceFormat: { type: "custom", minMove: 0.01, formatter: (value) => formatSigned(value, "%") },
      });
      return [symbol, { line, points: [] }];
    }),
  );
  chart.subscribeCrosshairMove((event) => drawLegend(event.time ?? null));
}

function drawComparison() {
  const start = rangeStart(shownBars(current), options.range);
  for (const [symbol, layer] of layers.compare) {
    const bars = aggregate(shownBars(symbol).filter((bar) => bar[BAR.time] >= start), options.interval);
    const base = bars[0]?.[BAR.open];
    layer.points = bars.map((bar) => ({ time: chartTime(bar), value: (bar[BAR.close] / base - 1) * 100 }));
    layer.line.setData(layer.points);
  }
  drawLegend(pointedAt);
}

function drawComparisonLegend() {
  $("legend").replaceChildren(
    el("span", "", "Change since the start of the range"),
    ...[...(layers.compare ?? [])].map(([symbol, { points }]) => {
      const point = pointedAt === null ? points.at(-1) : points.findLast(({ time }) => time <= pointedAt);
      return legendItem(symbol, formatSigned(point?.value, "%"), colorOf(symbol));
    }),
  );
}

/* ---------- Table ---------- */

function rangeBars() {
  const bars = shownBars(current);
  const start = rangeStart(bars, options.range);
  return aggregate(bars.filter((bar) => bar[BAR.time] >= start), options.interval);
}

function drawTable() {
  const table = el("table");
  const head = el("tr");
  for (const title of ["Time", "Open", "High", "Low", "Close", "Volume"]) {
    const cell = el("th", title === "Time" ? "text" : "", title);
    cell.scope = "col";
    head.append(cell);
  }
  table.createTHead().append(head);
  const body = table.createTBody();
  const bars = rangeBars().reverse();
  for (const bar of bars.slice(0, TABLE_LIMIT)) {
    const row = el("tr");
    row.append(
      el("td", "text", formatBarTime(bar)),
      ...bar.slice(1, 5).map((value) => el("td", "", formatPrice(value))),
      el("td", "", formatInteger(bar[BAR.volume])),
    );
    body.append(row);
  }
  $("bars-table").replaceChildren(table);
  const text = bars.length > TABLE_LIMIT
    ? `Newest ${formatInteger(TABLE_LIMIT)} of ${formatInteger(bars.length)} bars. The CSV holds them all.`
    : `${formatInteger(bars.length)} bars, newest first`;
  $("legend").replaceChildren(el("span", "", text));
}

/* ---------- Drawing the view ---------- */

function drawToolbar() {
  for (const group of document.querySelectorAll("#stock [data-option]")) setPressed(group, options[group.dataset.option]);
  for (const button of document.querySelectorAll('#stock [data-option="interval"] button')) {
    button.hidden = !INTERVALS[options.range].includes(button.value);
  }
  $("averages").checked = options.averages;
  $("averages").disabled = !hasPriceChart();
  $("extended").checked = options.extended;
  $("extended").disabled = isDaily() || tradesAroundTheClock(current);
}

function showNotice(text) {
  $("notice").hidden = !text;
  $("notice").textContent = text;
}

/** Draws the chosen form from the bars in memory. Returns false when there are none. */
function render(view) {
  clearChart();
  $("chart").hidden = options.chart === "table";
  $("bars-table").hidden = options.chart !== "table";
  if (!loadedBars(current)?.length) {
    $("legend").replaceChildren();
    return false;
  }
  if (options.chart === "table") {
    drawTable();
  } else if (options.chart === "compare") {
    buildComparison();
    drawComparison();
    // Room on the right, so the name labels do not cover the latest values.
    const bars = Math.max(...[...layers.compare.values()].map((layer) => layer.points.length));
    chart.timeScale().setVisibleLogicalRange({ from: 0, to: bars * 1.06 });
  } else {
    buildPriceChart();
    drawPriceChart();
    if (moment !== null) showMomentOnChart();
    else if (view) chart.timeScale().setVisibleLogicalRange(view);
    else showRange();
  }
  return true;
}

let turn = 0; // only the newest redraw may finish
async function redraw({ keepView = false } = {}) {
  turn += 1;
  const mine = turn;
  const isCurrent = () => mine === turn && !$("stock").hidden;
  const view = keepView ? chart?.timeScale().getVisibleLogicalRange() : null;
  const symbols = options.chart === "compare" ? compared() : [current];
  drawToolbar();
  onWatch(symbols);

  // Draw what is in memory at once, then again only if the server had something newer.
  const stamps = () => symbols.map((symbol) => stamp(symbol, kind())).join();
  const before = stamps();
  showNotice(render(view) ? "" : "Loading price history");
  try {
    await Promise.all(symbols.map((symbol) => loadBars(symbol, kind())));
    if (!isCurrent()) return;
    if (stamps() !== before) {
      showNotice(render(view) ? "" : "No price history yet. It is still being loaded.");
    }
    if (loadedBars(current)?.length) moment = null;
    else setTimeout(() => isCurrent() && redraw(), 3000);
  } catch (error) {
    if (!isCurrent()) return;
    if (!loadedBars(current)?.length) showNotice(`${error.message} Trying again.`);
    setTimeout(() => isCurrent() && redraw({ keepView: true }), 3000);
  }
}

// Comparisons, tables and corrections to older bars need a full pass, at most once a second.
const redrawData = throttle(() => {
  if ($("stock").hidden || !loadedBars(current)) return;
  if (options.chart === "table") drawTable();
  else if (layers.compare) drawComparison();
  else if (layers.price) drawPriceChart();
}, 1000);

function drawHeadline(movement = 0) {
  const quote = state.quotes.get(current);
  const details = state.bySymbol.get(current);
  const percent = dayPercent(quote);
  $("symbol").textContent = current;
  $("alert-price").placeholder = quote ? formatPrice(quote.latest_price) : "";
  $("company").textContent = details.name === current ? "" : details.name;
  $("price").textContent = formatPrice(quote?.latest_price);
  flash($("price"), movement);
  $("change").className = `change ${directionOf(percent)}`;
  $("change").textContent = percent === null
    ? ""
    : `${arrowOf(percent)} ${formatSigned(dayChange(quote))} (${formatSigned(percent, "%")})`;
  $("as-of").textContent = quote
    ? `${details.sector}. Last trade ${formatFull(quote.latest_timestamp)} ET`
    : "Waiting for the first price";

  const figures = [
    ["Open", formatPrice(quote?.day_open)],
    ["High", formatPrice(quote?.day_high)],
    ["Low", formatPrice(quote?.day_low)],
    ["Previous close", formatPrice(quote?.previous_close)],
    ["Volume", formatCompact(quote?.day_volume)],
    ["Last hour", formatSigned(hourPercent(quote), "%")],
  ];
  const stats = $("stats");
  if (!stats.childElementCount) {
    stats.append(...figures.map(([label]) => {
      const group = el("div");
      group.append(el("dt", "", label), el("dd"));
      return group;
    }));
  }
  figures.forEach(([, value], index) => { stats.children[index].lastChild.textContent = value; });
  document.title = quote
    ? `${current} ${formatPrice(quote.latest_price)} ${formatSigned(percent, "%")}`
    : `${current} | Stock Market Pipeline`;
}

/* ---------- Live trades ---------- */

let pendingTrades = []; // trades of the current stock that are not on screen yet

function tapeRow({ time, price, volume, movement }) {
  const row = el("li");
  row.append(
    el("span", "muted", formatClock(time)),
    el("span", `value ${directionOf(movement)}`, `${arrowOf(movement)} ${formatPrice(price)}`),
    el("span", "muted size", volume ? formatCompact(volume) : ""),
  );
  return row;
}

function drawTapeNote() {
  const market = state.status.market;
  const closed = market?.session === "closed" && !tradesAroundTheClock(current);
  $("tape-note").textContent = tapes.get(current)?.length
    ? "Time, price and size, newest first."
    : closed
      ? `The market is closed. It next opens ${formatDayTime(Date.parse(market.next_open))} ET.`
      : "Trades appear here the moment they happen.";
}

function drawTape() {
  pendingTrades = [];
  drawTapeNote();
  $("tape").replaceChildren(...(tapes.get(current) ?? []).map(tapeRow));
}

function drawNewTrades() {
  const tape = $("tape");
  if (!tape.childElementCount) drawTapeNote();
  tape.prepend(...pendingTrades.slice(-TAPE_LENGTH).reverse().map(tapeRow));
  while (tape.childElementCount > TAPE_LENGTH) tape.lastElementChild.remove();
  pendingTrades = [];
}

/* ---------- Watchlist ---------- */

const watchRows = new Map();

function watchRow(symbol) {
  const spark = sparkline(64, 26);
  const price = el("b");
  const percent = el("span");
  const figures = el("span", "figures");
  figures.append(price, percent);
  const name = el("span", "who");
  name.append(el("b", "", symbol), el("span", "muted", state.bySymbol.get(symbol).name));
  const button = el("button");
  button.type = "button";
  button.append(name, spark.node, figures);
  button.addEventListener("click", () => openStock(symbol));
  button.addEventListener("pointerenter", () => loadBars(symbol).catch(() => {})); // ready before the click
  const row = el("li");
  row.append(button);
  return { row, button, spark, price, percent };
}

function fillWatchRow(symbol, movement = 0) {
  const row = watchRows.get(symbol);
  if (!row) return;
  const quote = state.quotes.get(symbol);
  const percent = dayPercent(quote);
  row.price.textContent = formatPrice(quote?.latest_price);
  row.percent.textContent = percent === null ? "" : `${arrowOf(percent)} ${formatSigned(percent, "%")}`;
  row.percent.className = directionOf(percent);
  flash(row.price, movement);
}

function drawSparks() {
  for (const [symbol, { spark }] of watchRows) spark.draw(state.sparks.get(symbol));
}

function drawWatchlist() {
  watchRows.clear();
  for (const symbol of watchlist) watchRows.set(symbol, watchRow(symbol));
  const rows = [...watchRows.values()].map(({ row }) => row);
  $("watchlist").replaceChildren(...(rows.length ? rows : [el("li", "muted pad", "Empty. Open a stock and add it here.")]));
  for (const symbol of watchlist) fillWatchRow(symbol);
  watchRows.get(current)?.button.setAttribute("aria-current", "true");
  drawSparks();
  const listed = watchlist.includes(current);
  $("star").textContent = listed ? "Remove from watchlist" : "Add to watchlist";
}

/* ---------- Figures and similar stocks ---------- */

let yearMeter = null;

function buildFigures() {
  yearMeter = rangeMeter();
  $("year-range").append(yearMeter.node);
}

function drawFigures() {
  const quote = state.quotes.get(current);
  const known = state.statistics.get(current);
  const year = yearRange(current);
  yearMeter.set(year?.position ?? null, "");
  setText($("year-low"), formatPrice(year?.low));
  setText($("year-high"), formatPrice(year?.high));
  for (const [id, base] of [["month", "month_ago_close"], ["ytd", "year_start_close"], ["year", "year_ago_close"]]) {
    fillPercent($(`change-${id}`), percentFrom(quote?.latest_price, known?.[base]));
  }
  setText($("average-volume"), known?.average_volume ? formatCompact(known.average_volume) : "–");
}

function drawPeers() {
  const { sector } = state.bySymbol.get(current);
  $("peers-title").textContent = sector === "Index" ? "Other indexes" : `Most traded in ${sector}`;
  const value = (stock) => (sector === "Index" ? 0 : dayValue(state.quotes.get(stock.symbol)) ?? 0);
  const peers = state.stocks
    .filter((stock) => stock.sector === sector && stock.symbol !== current)
    .sort((a, b) => value(b) - value(a))
    .slice(0, PEERS);
  $("peers").replaceChildren(
    ...peers.map(({ symbol, name }) => {
      const quote = state.quotes.get(symbol);
      const who = el("span", "who");
      who.append(el("b", "", sector === "Index" ? name : symbol));
      if (sector !== "Index") who.append(el("span", "muted", name));
      const percent = el("span", "value");
      fillPercent(percent, dayPercent(quote));
      const button = el("button");
      button.type = "button";
      button.append(who, el("span", "muted", formatPrice(quote?.latest_price)), percent);
      button.addEventListener("click", () => openStock(symbol));
      const row = el("li");
      row.append(button);
      return row;
    }),
  );
}

const drawAside = throttle(() => {
  if ($("stock").hidden) return;
  drawFigures();
  drawPeers();
}, 1000);

/* ---------- Public ---------- */

function setOption(name, value) {
  // The bars on screen stay the same, so the zoom level can too.
  const keepView = name === "averages" || (name === "chart" && hasPriceChart(value) && hasPriceChart());
  options[name] = value;
  if (name === "range") [options.interval] = INTERVALS[value];
  for (const [key, setting] of Object.entries(options)) storage.set(key, String(setting));
  redraw({ keepView });
}

export const stock = {
  init({ watch }) {
    onWatch = watch;
    buildFigures();
    for (const group of document.querySelectorAll("#stock [data-option]")) {
      group.addEventListener("click", (event) => {
        const button = event.target.closest("button");
        if (button) setOption(group.dataset.option, button.value);
      });
    }
    $("averages").addEventListener("change", (event) => setOption("averages", event.target.checked));
    $("extended").addEventListener("change", (event) => setOption("extended", event.target.checked));
    $("star").addEventListener("click", () => {
      watchlist = watchlist.includes(current) ? watchlist.filter((symbol) => symbol !== current) : [...watchlist, current];
      storage.set("watchlist", watchlist.join());
      drawWatchlist();
      if (options.chart === "compare") redraw();
    });
    $("download-bars").addEventListener("click", () =>
      downloadCsv(
        `${current}-${options.range}-${isDaily() ? options.interval : `${options.interval}m`}.csv`,
        [isDaily() ? "date" : "time_utc", "open", "high", "low", "close", "volume"],
        rangeBars().map(([time, ...values]) => [new Date(time * 1000).toISOString().slice(0, isDaily() ? 10 : undefined), ...values]),
      ));
  },

  /** A new connection may have missed trades, so history in memory is fetched again when next shown. */
  reset() {
    expire();
    const saved = storage.get("watchlist", null);
    watchlist = (saved === null ? state.stocks.slice(0, 5).map(({ symbol }) => symbol) : saved.split(","))
      .filter((symbol) => state.bySymbol.has(symbol));
  },

  show(symbol) {
    const wanted = state.bySymbol.has(symbol) ? symbol : current ?? watchlist[0] ?? state.stocks[0].symbol;
    const keepView = wanted === current && moment === null;
    current = wanted;
    storage.set("symbol", current);
    drawHeadline();
    drawWatchlist();
    drawFigures();
    drawPeers();
    drawTape();
    redraw({ keepView });
  },

  hide() {
    clearChart();
    onWatch([]);
  },

  showMoment(symbol, seconds) {
    moment = seconds;
    Object.assign(options, { range: "1D", interval: "1" });
    if (!hasPriceChart()) options.chart = "candles";
    if (!isRegularHours(seconds)) options.extended = true;
    openStock(symbol);
  },

  /** Every trade of a watched symbol: kept at once, drawn with the next frame. */
  trade(event, movement) {
    addTrade(event.symbol, event);
    const trade = { ...event, movement };
    tapes.set(event.symbol, [trade, ...(tapes.get(event.symbol) ?? [])].slice(0, TAPE_LENGTH));
    if (event.symbol === current) pendingTrades.push(trade);
  },

  bar(event) {
    replaceBar(event.symbol, event);
    redrawData();
  },

  update(moved) {
    for (const [symbol, movement] of moved) fillWatchRow(symbol, movement);
    if (moved.has(current)) drawHeadline(moved.get(current));
    drawAside();
    if (!hasPriceChart()) redrawData();
    else if (pendingTrades.length) drawLatest();
    if (pendingTrades.length) drawNewTrades();
  },

  summaryChanged: drawSparks,
  alertsChanged: drawPriceLines,

  statisticsChanged() {
    if (current) drawAside();
  },

  current: () => current,

  statusChanged() {
    if (current) drawTapeNote();
  },

  retheme() {
    if (current) redraw({ keepView: true });
  },
};
