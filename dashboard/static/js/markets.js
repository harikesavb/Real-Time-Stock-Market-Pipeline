// Markets: indexes, map of every stock, sectors, movers and volume spikes.

import {
  $, arrowOf, dayChange, dayPercent, directionOf, el, fillPercent, formatCompact, formatDayTime, formatPrice,
  formatSigned, flash, hourPercent, isCompany, openStock, rangeMeter, setPressed, setText, sparkline, state, storage,
  throttle, yearRange,
} from "./core.js";

const FULL_COLOR_AT = 3; // percent change at which a tile reaches its strongest color
const LIST_LENGTH = 8;
const MAP_COLUMNS = 3;

const tiles = new Map();
const sectorItems = new Map();
let focusedSector = null;
let period = storage.get("movers", "day");
let showMoment = () => {};

/* ---------- Indexes ---------- */

const indexCards = new Map();

function buildIndexes() {
  indexCards.clear();
  for (const stock of state.stocks.filter(({ sector }) => sector === "Index")) {
    const card = { node: el("button", "card index"), price: el("b"), change: el("span"), spark: sparkline(96, 34) };
    card.node.type = "button";
    const text = el("span", "index-text");
    text.append(el("span", "muted", stock.name), card.price, card.change);
    card.node.append(text, card.spark.node);
    card.node.addEventListener("click", () => openStock(stock.symbol));
    indexCards.set(stock.symbol, card);
  }
  $("indexes").replaceChildren(...[...indexCards.values()].map(({ node }) => node));
  $("indexes").hidden = !indexCards.size;
}

function fillIndex(symbol) {
  const card = indexCards.get(symbol);
  const quote = state.quotes.get(symbol);
  if (!card || !quote) return;
  const percent = dayPercent(quote);
  setText(card.price, formatPrice(quote.latest_price));
  setText(card.change, `${arrowOf(percent)} ${formatSigned(dayChange(quote))} (${formatSigned(percent, "%")})`);
  card.change.className = directionOf(percent);
}

const drawIndexSparks = () => {
  for (const [symbol, { spark }] of indexCards) spark.draw(state.sparks.get(symbol));
};

/* ---------- Hover card ---------- */

const hover = { symbol: null, node: null };

function buildHoverCard() {
  const node = $("hover-card");
  Object.assign(hover, {
    node, title: el("b"), name: el("span", "muted"), price: el("b", "hover-price"), change: el("span"),
    spark: sparkline(228, 44), meter: rangeMeter(), low: el("span", "muted"), high: el("span", "muted"), volume: el("p", "muted"),
  });
  const heading = el("p");
  heading.append(hover.title, " ", hover.name);
  const price = el("p");
  price.append(hover.price, " ", hover.change);
  const range = el("p", "hover-range");
  range.append(hover.low, hover.meter.node, hover.high);
  node.append(heading, price, hover.spark.node, el("p", "muted", "52-week range"), range, hover.volume);
}

function fillHoverCard() {
  const quote = state.quotes.get(hover.symbol);
  if (!quote) return;
  setText(hover.title, hover.symbol);
  setText(hover.name, state.bySymbol.get(hover.symbol).name);
  setText(hover.price, formatPrice(quote.latest_price));
  fillPercent(hover.change, dayPercent(quote));
  const year = yearRange(hover.symbol);
  hover.meter.set(year?.position ?? null, "");
  setText(hover.low, formatPrice(year?.low));
  setText(hover.high, formatPrice(year?.high));
  setText(hover.volume, `Volume today ${formatCompact(quote.day_volume)}`);
}

function showHoverCard(symbol, tile) {
  hover.symbol = symbol;
  fillHoverCard();
  hover.spark.draw(state.sparks.get(symbol));
  hover.node.hidden = false;
  // Below the tile and inside the window, or above it when there is no room.
  const box = tile.getBoundingClientRect();
  const { offsetWidth: width, offsetHeight: height } = hover.node;
  const top = box.bottom + height + 12 > innerHeight ? box.top - height - 8 : box.bottom + 8;
  hover.node.style.left = `${Math.min(Math.max(8, box.left + box.width / 2 - width / 2), innerWidth - width - 8)}px`;
  hover.node.style.top = `${Math.max(8, top)}px`;
}

function hideHoverCard() {
  hover.symbol = null;
  hover.node.hidden = true;
}

/* ---------- Map ---------- */

function paintTile(symbol) {
  const tile = tiles.get(symbol);
  const percent = dayPercent(state.quotes.get(symbol));
  if (!tile || percent === null) return;
  const strength = Math.min(1, Math.abs(percent) / FULL_COLOR_AT);
  tile.node.style.setProperty("--strength", strength.toFixed(2));
  tile.node.dataset.direction = directionOf(percent);
  tile.percent.textContent = formatSigned(percent);
}

function buildMap() {
  tiles.clear();
  const sectors = new Map();
  for (const stock of state.stocks) {
    if (stock.sector === "Index") continue;
    if (!sectors.has(stock.sector)) sectors.set(stock.sector, []);
    sectors.get(stock.sector).push(stock);
  }
  // Each sector goes to the shortest column. CSS columns would do this too, but then
  // every price change makes the browser lay out the whole map again.
  const columns = Array.from({ length: MAP_COLUMNS }, () => ({ node: el("div"), height: 0 }));
  for (const [sector, stocks] of [...sectors].sort((a, b) => b[1].length - a[1].length)) {
    const block = el("section", "map-sector");
    block.dataset.sector = sector;
    const grid = el("div", "tiles");
    for (const stock of stocks) {
      const node = el("button", "tile");
      node.type = "button";
      node.setAttribute("aria-label", `${stock.symbol}, ${stock.name}`);
      const percent = el("span", "tile-percent", "");
      node.append(el("span", "tile-symbol", stock.symbol.replace("-USD", "")), percent);
      node.addEventListener("click", () => openStock(stock.symbol));
      node.addEventListener("pointerenter", (event) => event.pointerType === "mouse" && showHoverCard(stock.symbol, node));
      node.addEventListener("pointerleave", hideHoverCard);
      tiles.set(stock.symbol, { node, percent });
      grid.append(node);
    }
    block.append(el("h2", "", sector), grid);
    const shortest = columns.reduce((best, column) => (column.height < best.height ? column : best));
    shortest.node.append(block);
    shortest.height += stocks.length + 8; // the heading is worth about a row of tiles
  }
  $("map").replaceChildren(...columns.map(({ node }) => node));
  focusSector(null);
}

function focusSector(sector) {
  focusedSector = sector;
  $("map").classList.toggle("focused", sector !== null);
  for (const block of document.querySelectorAll(".map-sector")) block.hidden = sector !== null && block.dataset.sector !== sector;
  for (const [name, item] of sectorItems) item.button.setAttribute("aria-pressed", String(name === sector));
}

function drawSectors() {
  const groups = new Map();
  let rising = 0;
  let falling = 0;
  let unchanged = 0;
  for (const stock of state.stocks) {
    const percent = dayPercent(state.quotes.get(stock.symbol));
    if (percent === null || !isCompany(stock)) continue;
    const group = groups.get(stock.sector) ?? { sum: 0, count: 0 };
    group.sum += percent;
    group.count += 1;
    groups.set(stock.sector, group);
    const direction = directionOf(percent);
    if (direction === "up") rising += 1;
    else if (direction === "down") falling += 1;
    else unchanged += 1;
  }

  const breadth = $("breadth");
  breadth.replaceChildren(
    el("span", "up", `▲ ${rising} rising`),
    el("span", "down", `▼ ${falling} falling`),
    el("span", "muted", `${unchanged} unchanged`),
  );

  const averages = [...groups].map(([sector, { sum, count }]) => [sector, sum / count]).sort((a, b) => b[1] - a[1]);
  const widest = Math.max(0.1, ...averages.map(([, average]) => Math.abs(average)));
  averages.forEach(([sector, average], position) => {
    let item = sectorItems.get(sector);
    if (!item) {
      const button = el("button");
      button.type = "button";
      button.setAttribute("aria-pressed", "false");
      item = { row: el("li"), button, bar: el("span", "bar"), value: el("span", "value") };
      const track = el("span", "track");
      track.append(item.bar);
      button.append(el("span", "", sector), track, item.value);
      button.addEventListener("click", () => focusSector(focusedSector === sector ? null : sector));
      item.row.append(button);
      sectorItems.set(sector, item);
    }
    item.bar.className = `bar ${average >= 0 ? "gain" : "loss"}`;
    item.bar.style.width = `${(Math.abs(average) / widest) * 50}%`;
    item.value.textContent = formatSigned(average, "%");
    const list = $("sectors");
    if (list.children[position] !== item.row) list.insertBefore(item.row, list.children[position] ?? null);
  });
}

function stockRow(symbol, middle, strong, className, onClick) {
  const button = el("button");
  button.type = "button";
  const name = el("span", "who");
  name.append(el("b", "", symbol), el("span", "muted", state.bySymbol.get(symbol)?.name ?? ""));
  button.append(name, el("span", "muted", middle), el("span", `value ${className}`, strong));
  button.addEventListener("click", onClick);
  const row = el("li");
  row.append(button);
  return row;
}

function drawMovers() {
  const measure = period === "hour" ? hourPercent : dayPercent;
  const changes = state.stocks
    .filter(isCompany)
    .map(({ symbol }) => ({ symbol, percent: measure(state.quotes.get(symbol)) }))
    .filter(({ percent }) => percent !== null)
    .sort((a, b) => b.percent - a.percent);
  const draw = (id, list) =>
    $(id).replaceChildren(
      ...list.map(({ symbol, percent }) =>
        stockRow(
          symbol,
          formatPrice(state.quotes.get(symbol).latest_price),
          `${arrowOf(percent)} ${formatSigned(percent, "%")}`,
          directionOf(percent),
          () => openStock(symbol),
        ),
      ),
    );
  draw("gainers", changes.filter(({ percent }) => percent > 0).slice(0, LIST_LENGTH));
  draw("losers", changes.filter(({ percent }) => percent < 0).slice(-LIST_LENGTH).reverse());
}

function drawSpikes() {
  if (!state.spikes.length) {
    $("spikes").replaceChildren(el("li", "muted pad", "None yet in the latest session."));
    return;
  }
  $("spikes").replaceChildren(
    ...state.spikes.map((spike) =>
      stockRow(
        spike.symbol,
        `${formatDayTime(spike.event_timestamp)}, ${formatCompact(spike.volume)}`,
        `${spike.spike_ratio.toFixed(1)}×`,
        "",
        () => showMoment(spike.symbol, spike.event_timestamp / 1000),
      ),
    ),
  );
}

const drawSummaries = throttle(() => {
  if ($("markets").hidden) return;
  drawSectors();
  drawMovers();
}, 500);

export const markets = {
  init(options) {
    showMoment = options.showMoment;
    buildHoverCard();
    addEventListener("scroll", hideHoverCard, { passive: true });
    setPressed($("movers-period"), period);
    $("movers-period").addEventListener("click", (event) => {
      const button = event.target.closest("button");
      if (!button) return;
      period = button.value;
      storage.set("movers", period);
      setPressed($("movers-period"), period);
      drawMovers();
    });
  },
  reset() {
    buildIndexes();
    buildMap();
  },
  hide: hideHoverCard,
  summaryChanged() {
    drawIndexSparks();
    drawSpikes();
  },
  show() {
    for (const symbol of indexCards.keys()) fillIndex(symbol);
    drawIndexSparks();
    for (const symbol of tiles.keys()) paintTile(symbol);
    drawSectors();
    drawMovers();
    drawSpikes();
  },
  update(moved) {
    for (const [symbol, movement] of moved) {
      paintTile(symbol);
      const tile = tiles.get(symbol);
      if (tile) flash(tile.percent, movement);
      if (indexCards.has(symbol)) {
        fillIndex(symbol);
        flash(indexCards.get(symbol).price, movement);
      }
    }
    if (moved.has(hover.symbol)) fillHoverCard();
    drawSummaries();
  },
};
