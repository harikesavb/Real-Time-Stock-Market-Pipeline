// Screener: every stock in one sortable, filterable table.

import {
  $, dayPercent, dayValue, downloadCsv, el, fillPercent, flash, formatCompact, formatPrice, hourPercent, openStock,
  percentFrom, rangeMeter, rangePosition, setText, state, throttle, yearRange,
} from "./core.js";

const COLUMNS = [
  { key: "symbol", title: "Symbol", text: true },
  { key: "name", title: "Company", text: true },
  { key: "sector", title: "Sector", text: true },
  { key: "price", title: "Price" },
  { key: "day", title: "Today" },
  { key: "hour", title: "Last hour" },
  { key: "year", title: "1 year" },
  { key: "range", title: "Day range" },
  { key: "yearPosition", title: "52-week range" },
  { key: "volume", title: "Volume" },
  { key: "value", title: "Value traded" },
];
const FILTERS = {
  "": () => true,
  up: (row) => row.day > 0,
  down: (row) => row.day < 0,
  up2: (row) => row.day > 2,
  down2: (row) => row.day < -2,
};
const RANGES = {
  "": () => true,
  high: (row) => row.range >= 0.95,
  low: (row) => row.range !== null && row.range <= 0.05,
  yearHigh: (row) => row.yearHigh !== null && row.price >= row.yearHigh * 0.95,
  yearLow: (row) => row.yearLow !== null && row.price <= row.yearLow * 1.05,
};

let sort = { key: "value", descending: true };
let visible = [];
const lines = new Map();

function rowFor(stock) {
  const quote = state.quotes.get(stock.symbol);
  const year = yearRange(stock.symbol);
  return {
    ...stock,
    price: quote?.latest_price ?? null,
    day: dayPercent(quote),
    hour: hourPercent(quote),
    year: percentFrom(quote?.latest_price, state.statistics.get(stock.symbol)?.year_ago_close),
    range: rangePosition(quote),
    yearPosition: year?.position ?? null,
    yearHigh: year?.high ?? null,
    yearLow: year?.low ?? null,
    volume: quote?.day_volume ?? null,
    value: dayValue(quote),
  };
}

function matchingRows() {
  const text = $("filter-text").value.trim().toLowerCase();
  const sector = $("filter-sector").value;
  const change = FILTERS[$("filter-change").value];
  const range = RANGES[$("filter-range").value];
  const { key, descending } = sort;
  const direction = descending ? -1 : 1;
  return state.stocks
    .filter((stock) => stock.sector !== "Index")
    .filter((stock) => !sector || stock.sector === sector)
    .filter((stock) => !text || stock.symbol.toLowerCase().includes(text) || stock.name.toLowerCase().includes(text))
    .map(rowFor)
    .filter((row) => change(row) && range(row))
    .sort((a, b) => {
      // Missing values stay at the bottom in either direction.
      if (a[key] === null || b[key] === null) return (a[key] === null) - (b[key] === null);
      const order = typeof a[key] === "string" ? a[key].localeCompare(b[key]) : a[key] - b[key];
      return order * direction || a.symbol.localeCompare(b.symbol);
    });
}

function lineFor(symbol) {
  let line = lines.get(symbol);
  if (line) return line;
  const node = el("tr");
  const cells = Object.fromEntries(COLUMNS.map(({ key, text }) => [key, el("td", text ? "text" : "")]));
  const link = el("a", "", symbol);
  link.href = `#/stock/${encodeURIComponent(symbol)}`;
  cells.symbol.append(link);
  const meters = { range: rangeMeter(), yearPosition: rangeMeter() };
  for (const [key, meter] of Object.entries(meters)) cells[key].append(meter.node);
  node.append(...Object.values(cells));
  node.addEventListener("click", () => openStock(symbol));
  line = { node, cells, meters };
  lines.set(symbol, line);
  return line;
}

function fill(line, row) {
  const { cells, meters } = line;
  setText(cells.name, row.name);
  setText(cells.sector, row.sector);
  setText(cells.price, formatPrice(row.price));
  for (const key of ["day", "hour", "year"]) fillPercent(cells[key], row[key]);
  meters.range.set(row.range, `${Math.round(row.range * 100)}% of the way from today's low to its high`);
  meters.yearPosition.set(row.yearPosition, `52 weeks: ${formatPrice(row.yearLow)} to ${formatPrice(row.yearHigh)}`);
  setText(cells.volume, formatCompact(row.volume));
  setText(cells.value, row.value === null ? "–" : `$${formatCompact(row.value)}`);
}

function draw() {
  if ($("screener").hidden) return;
  visible = matchingRows();
  const body = $("screener-table").tBodies[0];
  visible.forEach((row, position) => {
    const line = lineFor(row.symbol);
    fill(line, row);
    if (body.children[position] !== line.node) body.insertBefore(line.node, body.children[position] ?? null);
  });
  while (body.childElementCount > visible.length) body.lastElementChild.remove();
  $("match-count").textContent = `${visible.length} of ${state.stocks.filter(({ sector }) => sector !== "Index").length}`;
}

function drawHead() {
  const head = el("tr");
  for (const { key, title, text } of COLUMNS) {
    const cell = el("th", text ? "text" : "");
    cell.scope = "col";
    const active = sort.key === key;
    cell.setAttribute("aria-sort", active ? (sort.descending ? "descending" : "ascending") : "none");
    const button = el("button", "", active ? `${title} ${sort.descending ? "↓" : "↑"}` : title);
    button.type = "button";
    button.addEventListener("click", () => {
      sort = { key, descending: active ? !sort.descending : !text };
      drawHead();
      draw();
    });
    cell.append(button);
    head.append(cell);
  }
  $("screener-table").tHead.replaceChildren(head);
}

const redraw = throttle(draw, 1000);

export const screener = {
  init() {
    for (const id of ["filter-text", "filter-sector", "filter-change", "filter-range"]) $(id).addEventListener("input", draw);
    $("download-screener").addEventListener("click", () =>
      downloadCsv(
        "screener.csv",
        ["symbol", "company", "sector", "price", "day_percent", "hour_percent", "year_percent", "year_low", "year_high", "volume"],
        visible.map((row) => [
          row.symbol, row.name, row.sector, row.price, row.day?.toFixed(2), row.hour?.toFixed(2), row.year?.toFixed(2),
          row.yearLow, row.yearHigh, row.volume,
        ]),
      ),
    );
    drawHead();
  },
  reset() {
    const sectors = [...new Set(state.stocks.map((stock) => stock.sector))].filter((sector) => sector !== "Index").sort();
    const chosen = $("filter-sector").value;
    $("filter-sector").replaceChildren(new Option("All sectors", ""), ...sectors.map((sector) => new Option(sector, sector)));
    $("filter-sector").value = sectors.includes(chosen) ? chosen : "";
    lines.clear();
    $("screener-table").tBodies[0].replaceChildren();
  },
  show: draw,
  update(moved) {
    // Prices change at once; the order settles once a second so rows do not jump about.
    for (const [symbol, movement] of moved) {
      const line = lines.get(symbol);
      if (!line?.node.isConnected) continue;
      fill(line, rowFor(state.bySymbol.get(symbol)));
      flash(line.cells.price, movement);
    }
    redraw();
  },
};
