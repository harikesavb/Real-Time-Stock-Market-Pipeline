// Pipeline: health of every stage, throughput, delays and Kestra runs.

import { $, css, el, formatCompact, formatDayTime, formatDelay, formatInteger, formatTime, state, tickMarkFormatter, toEastern } from "./core.js";

const REFRESH_MS = 3000;
const FLOW_NAMES = {
  "01_ingest_check": "Check ingestion",
  "02_dbt_run": "Build dbt models",
  "03_dbt_test": "Test dbt models",
  "04_full_pipeline": "Full pipeline",
};
const FINISHED = new Set(["SUCCESS", "WARNING", "FAILED", "KILLED", "CANCELLED", "SKIPPED"]);

let details = null;
let timer = 0;
let startedRun = null;
const charts = {};

function stageList() {
  const { feed, kafka, warehouse } = state.status;
  const runs = details?.runs;
  const lastBuild = runs?.find((run) => run.flow === "02_dbt_run" && FINISHED.has(run.state));
  const lastTest = runs?.find((run) => run.flow === "03_dbt_test" && FINISHED.has(run.state));
  const feedHealth = { streaming: "good", polling: "warn" }[feed?.mode] ?? "bad";
  const delivery = state.delivery;
  return [
    ["Yahoo Finance", feedHealth, [
      { streaming: "Streaming", polling: "Stream interrupted, polling instead", down: "Not responding" }[feed?.mode] ?? "Waiting",
      feed?.symbols ? `${formatInteger(feed.streaming)} of ${formatInteger(feed.symbols)} symbols live` : "",
      delivery ? `Last trade ${formatDelay(delivery.feed_ms)} old on arrival` : "",
    ]],
    ["Kafka", kafka?.ok ? "good" : "bad", [
      kafka?.ok ? "Connected" : "Not responding",
      kafka?.lag == null ? "" : `${formatInteger(kafka.lag)} events waiting`,
      feed?.ticks == null ? "" : `${formatInteger(feed.ticks)} trades since start`,
    ]],
    ["PostgreSQL", warehouse?.ok ? "good" : "bad", [
      warehouse?.ok ? `${formatInteger(warehouse.rows)} events stored since start` : "Not responding",
      details ? `About ${formatCompact(details.storage.bars)} bars, ${formatCompact(details.storage.bytes / 1e6)} MB on disk` : "",
      warehouse?.rejected ? `${formatInteger(warehouse.rejected)} malformed events rejected` : "",
    ]],
    ["dbt models", !runs ? "bad" : !lastBuild ? "warn" : lastBuild.state === "SUCCESS" && (!lastTest || lastTest.state === "SUCCESS") ? "good" : "bad", [
      !runs ? "Kestra is not responding" : lastBuild ? `Built ${formatDayTime(lastBuild.started)}` : "No scheduled build yet",
      lastTest ? `Tests ${lastTest.state === "SUCCESS" ? "passed" : "failed"} ${formatTime(lastTest.started)}` : "",
      "Live views, always current",
    ]],
    ["This browser", state.connected ? "good" : "bad", [
      state.connected ? "Connected" : "Reconnecting",
      state.roundTrip == null ? "" : `${Math.max(1, Math.round(state.roundTrip))} ms round trip`,
      delivery ? `Last trade reached you in ${formatDelay(delivery.delivered)}` : "Waiting for the next trade",
    ]],
  ];
}

function drawStages() {
  $("stages").replaceChildren(
    ...stageList().map(([name, health, lines]) => {
      const item = el("li", health);
      const title = el("h2");
      const dot = el("span", "dot");
      dot.setAttribute("role", "img");
      dot.setAttribute("aria-label", { good: "Healthy", warn: "Attention", bad: "Problem" }[health]);
      title.append(dot, name);
      item.append(title, ...lines.filter(Boolean).map((line) => el("p", "muted", line)));
      return item;
    }),
  );
}

function buildChart(id, formatter, definitions) {
  charts[id]?.chart.remove();
  const { createChart, LineSeries, HistogramSeries } = LightweightCharts;
  const chart = createChart($(id), {
    autoSize: true,
    layout: {
      background: { color: css("--surface") },
      textColor: css("--ink-2"),
      fontFamily: getComputedStyle(document.body).fontFamily,
      attributionLogo: false, // credited in the page footer
    },
    grid: { vertLines: { visible: false }, horzLines: { color: css("--line") } },
    rightPriceScale: { borderVisible: false, scaleMargins: { top: 0.1, bottom: 0.02 } },
    timeScale: { borderColor: css("--line"), timeVisible: true, secondsVisible: false, tickMarkFormatter },
    handleScroll: false,
    handleScale: false,
  });
  const series = definitions.map(({ key, color, bars }) => ({
    key,
    line: chart.addSeries(bars ? HistogramSeries : LineSeries, {
      color: css(color),
      lineWidth: 2,
      priceLineVisible: false,
      lastValueVisible: !bars,
      priceFormat: { type: "custom", formatter, minMove: 1 },
    }),
  }));
  charts[id] = { chart, series };
}

function buildCharts() {
  buildChart("trades-chart", formatCompact, [{ key: "trades", color: "--series-1", bars: true }]);
  buildChart("bars-chart", formatCompact, [{ key: "bars", color: "--series-1", bars: true }]);
  const delays = [
    { key: "feed_ms_p50", color: "--series-1", label: "Yahoo to pipeline" },
    { key: "write_ms_p50", color: "--series-2", label: "Pipeline to database" },
  ];
  buildChart("delay-chart", formatDelay, delays);
  $("delay-keys").replaceChildren(
    ...delays.map(({ color, label }) => {
      const item = el("span", "muted");
      const key = el("span", "key");
      key.style.borderColor = `var(${color})`;
      item.append(key, label);
      return item;
    }),
  );
}

function drawCharts() {
  if (!details) return;
  for (const { chart, series } of Object.values(charts)) {
    for (const { key, line } of series) {
      line.setData(
        details.metrics.map((row) => {
          const time = toEastern(row.minute / 1000);
          return row[key] == null ? { time } : { time, value: row[key] };
        }),
      );
    }
    chart.timeScale().fitContent();
  }
}

function drawRuns() {
  const table = $("runs");
  const head = el("tr");
  for (const title of ["Flow", "Result", "Started", "Took"]) {
    const cell = el("th", title === "Took" ? "" : "text", title);
    cell.scope = "col";
    head.append(cell);
  }
  table.tHead.replaceChildren(head);
  const runs = details?.runs;
  if (!runs?.length) {
    const cell = el("td", "text muted", runs ? "No runs yet. The first scheduled run starts within five minutes." : "Kestra is starting or not responding.");
    cell.colSpan = 4;
    const row = el("tr");
    row.append(cell);
    table.tBodies[0].replaceChildren(row);
    return;
  }
  table.tBodies[0].replaceChildren(
    ...runs.map((run) => {
      const row = el("tr");
      const link = el("a", "", FLOW_NAMES[run.flow] ?? run.flow);
      link.href = `http://localhost:8080/ui/main/executions/stock_pipeline/${run.flow}/${run.id}`;
      link.target = "_blank";
      link.rel = "noreferrer";
      const flow = el("td", "text");
      flow.append(link);
      const health = run.state === "SUCCESS" ? "good" : FINISHED.has(run.state) ? "bad" : "warn";
      const result = el("td", `text ${health}`);
      result.append(el("span", "dot"), run.state.charAt(0) + run.state.slice(1).toLowerCase());
      row.append(
        flow,
        result,
        el("td", "text", formatDayTime(run.started)),
        el("td", "", formatDelay((run.ended ?? Date.now()) - run.started)),
      );
      return row;
    }),
  );
}

function followRun() {
  if (!startedRun) return;
  const run = details?.runs?.find(({ id }) => id === startedRun);
  if (!run) return;
  const done = FINISHED.has(run.state);
  $("run").disabled = !done;
  $("run-note").textContent = done
    ? run.state === "SUCCESS" ? "Run finished. Models built and all tests passed." : "Run failed. Open it in Kestra to see why."
    : "Running: checking ingestion, building models, testing them.";
  if (done) startedRun = null;
}

async function refresh() {
  clearTimeout(timer);
  if ($("pipeline").hidden) return;
  try {
    const response = await fetch("/api/pipeline");
    if (response.ok) details = await response.json();
  } catch { /* the connection indicator already reports this */ }
  if ($("pipeline").hidden) return;
  drawStages();
  drawCharts();
  drawRuns();
  followRun();
  timer = setTimeout(refresh, REFRESH_MS);
}

async function startRun() {
  $("run").disabled = true;
  $("run-note").textContent = "Starting";
  try {
    const response = await fetch("/api/pipeline/run", { method: "POST", headers: { "X-Requested-With": "dashboard" } });
    const body = await response.json();
    if (!response.ok) throw new Error(body.detail);
    startedRun = body.id;
    $("run-note").textContent = "Running: checking ingestion, building models, testing them.";
    refresh();
  } catch (error) {
    $("run").disabled = false;
    $("run-note").textContent = error.message || "The run could not be started.";
  }
}

export const pipeline = {
  init() {
    $("run").addEventListener("click", startRun);
  },
  reset() {},
  show() {
    if (!charts["trades-chart"]) buildCharts();
    drawStages();
    drawRuns();
    refresh();
  },
  retheme() {
    if (!charts["trades-chart"]) return;
    buildCharts();
    drawCharts();
  },
  update() {},
  statusChanged() {
    if (!$("pipeline").hidden) drawStages();
  },
};
