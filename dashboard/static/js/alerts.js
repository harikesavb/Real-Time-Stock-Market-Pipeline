// Price alerts: the list beside the chart, and the notice when one goes off.
// The server checks the prices, so alerts also go off while this page is closed.

import { $, el, formatFull, formatPrice, openStock, setText, state } from "./core.js";

const TOAST_MS = 15000;
const HEADERS = { "X-Requested-With": "dashboard", "Content-Type": "application/json" };

let currentSymbol = () => null;
let onChange = () => {};

export const alertsFor = (symbol) => state.alerts.filter((alert) => alert.symbol === symbol && !alert.triggered_at);

async function request(path, options) {
  let response;
  try {
    response = await fetch(path, { headers: HEADERS, ...options });
  } catch {
    throw new Error("The dashboard server is not responding.");
  }
  if (response.ok) return;
  const { detail } = await response.json().catch(() => ({}));
  throw new Error(typeof detail === "string" ? detail : "Enter a price above zero.");
}

async function add(event) {
  event.preventDefault();
  const input = $("alert-price");
  const price = input.value;
  input.value = ""; // at once, so the next price can be typed while this one is saved
  setText($("alert-note"), "");
  // Browsers show this question only in response to a click.
  if ("Notification" in window && Notification.permission === "default") Notification.requestPermission();
  try {
    await request("/api/alerts", {
      method: "POST",
      body: JSON.stringify({ symbol: currentSymbol(), price: Number(price) }),
    });
  } catch (error) {
    setText($("alert-note"), error.message);
    input.value ||= price;
  }
}

function alertRow(alert) {
  const open = el("button", "alert-open");
  open.type = "button";
  open.append(
    el("b", "", alert.symbol),
    el("span", "", `${alert.is_above ? "rises to" : "falls to"} ${formatPrice(alert.price)}`),
  );
  if (alert.triggered_at) open.append(el("span", "muted", `Reached ${formatFull(alert.triggered_at)} ET`));
  open.addEventListener("click", () => openStock(alert.symbol));
  const remove = el("button", "icon-button", "×");
  remove.type = "button";
  remove.setAttribute("aria-label", `Remove the ${alert.symbol} alert at ${formatPrice(alert.price)}`);
  remove.addEventListener("click", () =>
    request(`/api/alerts/${alert.id}`, { method: "DELETE" }).catch((error) => setText($("alert-note"), error.message)));
  const row = el("li", alert.triggered_at ? "reached" : "");
  row.append(open, remove);
  return row;
}

export function drawAlerts() {
  // Waiting alerts first, then the most recently reached.
  const order = [...state.alerts].sort((a, b) => (b.triggered_at ?? Infinity) - (a.triggered_at ?? Infinity) || b.id - a.id);
  $("alerts").replaceChildren(
    ...(order.length ? order.map(alertRow) : [el("li", "muted pad", "None yet. Enter a price for this stock above.")]),
  );
}

function announce(alert) {
  const text = `${alert.symbol} ${alert.is_above ? "rose to" : "fell to"} ${formatPrice(alert.triggered_price)}`;
  const toast = el("div", "toast");
  const open = el("button", "", text);
  open.type = "button";
  open.append(el("span", "muted", `Your alert was set at ${formatPrice(alert.price)}`));
  const close = el("button", "icon-button", "×");
  close.type = "button";
  close.setAttribute("aria-label", "Dismiss");
  toast.append(open, close);
  $("toasts").append(toast);
  const dismiss = () => toast.remove();
  open.addEventListener("click", () => {
    openStock(alert.symbol);
    dismiss();
  });
  close.addEventListener("click", dismiss);
  setTimeout(dismiss, TOAST_MS);

  if (document.hidden && "Notification" in window && Notification.permission === "granted") {
    const notice = new Notification(text, { body: `Your alert was set at ${formatPrice(alert.price)}`, tag: `alert-${alert.id}` });
    notice.addEventListener("click", () => {
      window.focus();
      openStock(alert.symbol);
    });
  }
}

function changed() {
  drawAlerts();
  onChange();
}

export const alerts = {
  init(options) {
    ({ currentSymbol, onChange } = options);
    $("alert-form").addEventListener("submit", add);
  },
  replace(list) {
    // After a reconnect, anything that went off in the meantime is still announced.
    const waiting = new Set(state.alerts.filter((alert) => !alert.triggered_at).map(({ id }) => id));
    state.alerts = list;
    list.filter((alert) => alert.triggered_at && waiting.has(alert.id)).forEach(announce);
    changed();
  },
  triggered(alert) {
    state.alerts = state.alerts.map((known) => (known.id === alert.id ? alert : known));
    announce(alert);
    changed();
  },
};
