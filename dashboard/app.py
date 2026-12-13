"""Live dashboard backend.

Trades travel Kafka -> this service -> browser over a WebSocket, so a price shows up
without waiting for a database write or a page refresh. A browser receives every
trade of the symbols it is looking at immediately, and all other symbols as one
combined update ten times a second. PostgreSQL supplies history and, at intervals,
the authoritative quote figures.
"""

import asyncio
import csv
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from threading import Event, Thread
from typing import Any

import httpx
from confluent_kafka import OFFSET_END, Consumer, TopicPartition
from fastapi import Depends, FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [dashboard] %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("dashboard")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock_prices")
KAFKA_BARS_TOPIC = os.getenv("KAFKA_BARS_TOPIC", "stock_bars")
POSTGRES = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "stocks"),
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "admin"),
    "connect_timeout": 5,
}
PRODUCER_URL = os.getenv("PRODUCER_URL", "http://producer:8082")
CONSUMER_URL = os.getenv("CONSUMER_URL", "http://consumer:8081")
KESTRA_URL = os.getenv("KESTRA_URL", "http://kestra:8080")
KESTRA_AUTH = (os.getenv("KESTRA_USERNAME", ""), os.getenv("KESTRA_PASSWORD", ""))
KESTRA_NAMESPACE = "stock_pipeline"
KESTRA_FLOW = "04_full_pipeline"
UNIVERSE_FILE = Path(os.getenv("UNIVERSE_FILE", "/app/stock_universe.csv"))
STATIC = Path(__file__).parent / "static"

COMBINE_SECONDS = 0.1
STATUS_SECONDS = 2
WATCH_SECONDS = 20
QUOTES_SECONDS = 20
LOADING_SECONDS = 5
SUMMARY_SECONDS = 60
CLIENT_QUEUE_SIZE = 5000
MAX_WATCHED = 8
MAX_ALERTS = 200


@dataclass(frozen=True)
class Stock:
    symbol: str
    name: str
    sector: str


INDEX_NAMES = {
    "^GSPC": "S&P 500",
    "^IXIC": "Nasdaq Composite",
    "^DJI": "Dow Jones",
    "^RUT": "Russell 2000",
    "^VIX": "Volatility (VIX)",
}
CRYPTO_NAMES = {
    "BTC-USD": "Bitcoin",
    "ETH-USD": "Ethereum",
    "SOL-USD": "Solana",
    "BNB-USD": "BNB",
    "LTC-USD": "Litecoin",
}


def describe(symbol: str) -> Stock:
    """Name and sector of a symbol that is not in the S&P 500 list."""
    if symbol.startswith("^"):
        return Stock(symbol, INDEX_NAMES.get(symbol, symbol), "Index")
    if symbol.endswith("-USD"):
        return Stock(symbol, CRYPTO_NAMES.get(symbol, symbol), "Crypto")
    return Stock(symbol, symbol, "Other")


def load_stocks(setting: str) -> list[Stock]:
    """Expands STOCKS the same way the producer does and adds names and sectors."""
    universe: dict[str, Stock] = {}
    if UNIVERSE_FILE.is_file():
        with UNIVERSE_FILE.open(encoding="utf-8") as file:
            universe = {row["symbol"]: Stock(**row) for row in csv.DictReader(file)}
    symbols: list[str] = []
    for item in (part.strip() for part in setting.upper().split(",")):
        symbols += universe if item == "SP500" else [item] if item else []
    return [universe.get(symbol) or describe(symbol) for symbol in dict.fromkeys(symbols)]


STOCKS = load_stocks(f"{os.getenv('STOCKS', 'AAPL,GOOGL,MSFT,AMZN,TSLA')},{os.getenv('INDEXES', '')}")
SYMBOLS = [stock.symbol for stock in STOCKS]
INDEX = {symbol: index for index, symbol in enumerate(SYMBOLS)}

QUOTES_SQL = """
    SELECT symbol, latest_price, latest_timestamp, previous_close,
           day_open, day_high, day_low, day_volume, baseline_price AS hour_ago_price
    FROM mart.latest_quotes
    WHERE symbol = ANY(%s)
"""
# About thirty points per symbol for the small charts.
SPARKS_SQL = """
    SELECT quotes.symbol, points.closes
    FROM mart.latest_quotes AS quotes
    CROSS JOIN LATERAL (
        SELECT array_agg(close::float8 ORDER BY slot) AS closes
        FROM (
            SELECT DISTINCT ON (slot) date_bin('30 minutes', bar_start, 'epoch') AS slot, close
            FROM mart.minute_bars
            WHERE symbol = quotes.symbol
              AND bar_start >= quotes.trading_date::timestamp AT TIME ZONE 'America/New_York'
            ORDER BY slot, bar_start DESC
        ) AS slots
    ) AS points
    WHERE quotes.symbol = ANY(%s)
"""
# The largest spike of each stock. The closing auction is left out because it is
# always the busiest minute of the day and would fill the list.
SPIKES_SQL = """
    SELECT * FROM (
        SELECT DISTINCT ON (symbol) symbol, event_timestamp, price, volume, spike_ratio
        FROM mart.volume_spikes
        WHERE is_volume_spike
          AND symbol = ANY(%s)
          AND price * volume >= 1000000
          AND (symbol LIKE '%%-USD'
               OR (event_timestamp AT TIME ZONE 'America/New_York')::time BETWEEN '09:40' AND '15:54')
        ORDER BY symbol, spike_ratio DESC
    ) AS largest
    ORDER BY spike_ratio DESC
    LIMIT 24
"""
BARS_SQL = """
    SELECT (extract(epoch FROM bar_start))::bigint, open::float8, high::float8,
           low::float8, close::float8, volume
    FROM mart.minute_bars
    WHERE symbol = %s
    ORDER BY bar_start
"""
DAILY_SQL = """
    SELECT (extract(epoch FROM day))::bigint, open::float8, high::float8, low::float8, close::float8, volume
    FROM mart.daily_bars
    WHERE symbol = %s AND is_complete
    ORDER BY day
"""
STATISTICS_SQL = """
    SELECT symbol, year_high, year_low, average_volume, month_ago_close, year_start_close, year_ago_close
    FROM mart.stock_statistics
    WHERE symbol = ANY(%s)
"""
METRICS_SQL = """
    SELECT minute, trades, bars, feed_ms_p50, feed_ms_p95, write_ms_p50, write_ms_p95
    FROM pipeline_metrics
    WHERE minute >= now() - interval '2 hours'
    ORDER BY minute
"""
STORAGE_SQL = """
    SELECT
        (SELECT greatest(sum(reltuples), 0)::bigint FROM pg_class
         WHERE oid IN (SELECT inhrelid FROM pg_inherits WHERE inhparent = 'raw_stock_prices'::regclass)) AS trades,
        (SELECT greatest(reltuples, 0)::bigint FROM pg_class WHERE oid = 'raw_minute_bars'::regclass) AS bars,
        pg_database_size(current_database()) AS bytes
"""


def epoch_ms(value: str | datetime) -> int:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return round(value.timestamp() * 1000)


def plain(row: dict[str, Any]) -> dict[str, Any]:
    """Converts database values to JSON types; timestamps become epoch milliseconds."""
    result = {}
    for key, value in row.items():
        if isinstance(value, datetime):
            value = epoch_ms(value)
        elif value is not None and not isinstance(value, (str, int, float, list)):
            value = float(value)
        result[key] = value
    return result


def to_wire(event: dict[str, Any], now_ms: int) -> dict[str, Any] | None:
    """The form of a Kafka event sent to browsers, or None for an unknown symbol."""
    if event["symbol"] not in INDEX:
        return None
    traded_at = epoch_ms(event["timestamp"])
    message = {
        "type": event.get("type", "tick"),
        "symbol": event["symbol"],
        "price": event["price"],
        "volume": event["volume"],
        "time": traded_at,
        "previous_close": event.get("previous_close"),
    }
    if message["type"] == "bar":
        message.update(open=event["open"], high=event["high"], low=event["low"])
    else:
        produced_at = epoch_ms(event["produced_at"]) if event.get("produced_at") else now_ms
        message["feed_ms"] = max(0, produced_at - traded_at)
        message["pipeline_ms"] = max(0, now_ms - produced_at)
    return message


class NewAlert(BaseModel):
    symbol: str = Field(max_length=10)
    price: float = Field(gt=0, lt=100_000_000, allow_inf_nan=False)


class Alerts:
    """Price alerts, checked against every trade here so they work with no page open."""

    TABLE = """
        CREATE TABLE IF NOT EXISTS price_alerts (
            id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            symbol VARCHAR(10) NOT NULL,
            price NUMERIC(10, 2) NOT NULL,
            is_above BOOLEAN NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            triggered_at TIMESTAMPTZ,
            triggered_price NUMERIC(10, 2)
        )
    """

    def __init__(self) -> None:
        self.items: dict[int, dict[str, Any]] = {}
        self.active: dict[str, list[dict[str, Any]]] = {}

    def load(self, rows: list[dict[str, Any]]) -> None:
        self.items = {row["id"]: row for row in rows}
        self.index()

    def add(self, row: dict[str, Any]) -> None:
        self.items[row["id"]] = row
        self.index()

    def remove(self, alert_id: int) -> None:
        self.items.pop(alert_id, None)
        self.index()

    def index(self) -> None:
        self.active = {}
        for alert in self.items.values():
            if alert["triggered_at"] is None:
                self.active.setdefault(alert["symbol"], []).append(alert)

    def check(self, symbol: str, price: float, time_ms: int) -> list[dict[str, Any]]:
        """Marks and returns the alerts this price sets off. Each goes off once."""
        reached = [
            alert
            for alert in self.active.get(symbol, ())
            if time_ms >= alert["created_at"]
            and (price >= alert["price"] if alert["is_above"] else price <= alert["price"])
        ]
        for alert in reached:
            alert.update(triggered_at=time_ms, triggered_price=price)
        if reached:
            self.index()
        return reached


class Combiner:
    """Folds the trades of one interval into a single update per symbol."""

    def __init__(self) -> None:
        self.items: dict[str, list] = {}
        self.newest: dict[str, Any] = {}
        self.added_at = 0.0

    def add(self, tick: dict[str, Any]) -> None:
        self.newest, self.added_at = tick, time.monotonic()
        item = self.items.get(tick["symbol"])
        price = tick["price"]
        if item is None:
            self.items[tick["symbol"]] = [
                INDEX[tick["symbol"]], price, tick["volume"], tick["time"], price, price, tick["previous_close"],
            ]
            return
        item[1] = price
        item[2] += tick["volume"]
        item[3] = tick["time"]
        item[4] = max(item[4], price)
        item[5] = min(item[5], price)
        item[6] = tick["previous_close"] or item[6]

    def take(self) -> dict[str, Any] | None:
        if not self.items:
            return None
        items, self.items = list(self.items.values()), {}
        waited_ms = round((time.monotonic() - self.added_at) * 1000)
        return {
            "type": "ticks",
            "items": items,
            "feed_ms": self.newest["feed_ms"],
            "pipeline_ms": self.newest["pipeline_ms"] + waited_ms,
        }


@dataclass(eq=False)
class Client:
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(CLIENT_QUEUE_SIZE))
    watching: frozenset[str] = frozenset()


class Hub:
    """Fans messages out to browsers. One slow browser never holds up the others."""

    def __init__(self) -> None:
        self.clients: set[Client] = set()

    def join(self) -> Client:
        client = Client()
        self.clients.add(client)
        return client

    def leave(self, client: Client) -> None:
        self.clients.discard(client)

    @property
    def watched(self) -> set[str]:
        return set().union(*(client.watching for client in self.clients))

    def broadcast(self, message: dict[str, Any], symbol: str | None = None) -> None:
        """Sends to everyone, or only to the browsers looking at one symbol."""
        targets = [client for client in self.clients if symbol is None or symbol in client.watching]
        if not targets:
            return
        text = json.dumps(message, separators=(",", ":"))
        for client in targets:
            try:
                client.queue.put_nowait(text)
            except asyncio.QueueFull:
                # Too far behind to catch up: disconnect so it reloads a fresh snapshot.
                self.leave(client)
                while not client.queue.empty():
                    client.queue.get_nowait()
                client.queue.put_nowait(None)


class Dashboard:
    def __init__(self) -> None:
        self.hub = Hub()
        self.combiner = Combiner()
        self.pool = AsyncConnectionPool(
            kwargs=POSTGRES, min_size=2, max_size=8, open=False, timeout=5, check=AsyncConnectionPool.check_connection
        )
        self.http = httpx.AsyncClient(timeout=1.5)
        self.stop = Event()
        self.quotes: dict[str, dict[str, Any]] = {}
        self.sparks: dict[str, list[float]] = {}
        self.spikes: list[dict[str, Any]] = []
        self.statistics: dict[str, dict[str, Any]] = {}
        self.alerts = Alerts()
        self.alerts_ready = False
        self.tasks: set[asyncio.Task] = set()
        self.status: dict[str, Any] = {"type": "status"}
        self.kafka_ok = False
        self.loading = True

    # -- Kafka ------------------------------------------------------------------

    def read_kafka(self, loop: asyncio.AbstractEventLoop) -> None:
        """Runs in a thread and follows both topics from their end, outside any group."""
        while not self.stop.is_set():
            consumer = Consumer(
                {
                    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                    "group.id": "dashboard",
                    "client.id": "stock-dashboard",
                    "enable.auto.commit": False,
                    "error_cb": self.on_kafka_error,
                }
            )
            try:
                topics = consumer.list_topics(timeout=5).topics
                consumer.assign(
                    [
                        TopicPartition(name, partition, OFFSET_END)
                        for name in (KAFKA_TOPIC, KAFKA_BARS_TOPIC)
                        for partition in topics[name].partitions
                    ]
                )
                self.kafka_ok = True
                log.info("Following Kafka topics %s and %s.", KAFKA_TOPIC, KAFKA_BARS_TOPIC)
                while not self.stop.is_set():
                    message = consumer.poll(0.5)
                    if message is None:
                        continue
                    if message.error():
                        raise RuntimeError(message.error())
                    self.kafka_ok = True
                    # Backfilled bars carry no "live" header. Skipping them unparsed keeps
                    # live trades prompt while days of history are being loaded.
                    if not message.headers():
                        continue
                    try:
                        wire = to_wire(json.loads(message.value()), round(time.time() * 1000))
                    except (ValueError, KeyError, TypeError) as exc:
                        log.warning("Skipped a malformed event: %r", exc)
                        continue
                    if wire is not None:
                        loop.call_soon_threadsafe(self.handle_event, wire)
            except KeyError as exc:
                self.kafka_ok = False
                log.info("Waiting for Kafka topic %s.", exc)
                self.stop.wait(1)
            except Exception as exc:  # noqa: BLE001
                self.kafka_ok = False
                log.warning("Kafka is unavailable (%s). Retrying.", exc)
                self.stop.wait(2)
            finally:
                consumer.close()

    def on_kafka_error(self, error) -> None:
        self.kafka_ok = False
        log.warning("Kafka: %s", error)

    def handle_event(self, event: dict[str, Any]) -> None:
        self.hub.broadcast(event, symbol=event["symbol"])
        if event["type"] == "tick":
            self.combiner.add(event)
            self.update_quote(event)
            if event["symbol"] in self.alerts.active:
                self.check_alerts(event["symbol"], event["price"], event["time"])

    def update_quote(self, tick: dict[str, Any]) -> None:
        """Keeps the snapshot current, so a newly opened page starts with live prices."""
        quote = self.quotes.get(tick["symbol"])
        if quote is None or tick["time"] < quote["latest_timestamp"]:
            return
        quote.update(
            latest_price=tick["price"],
            latest_timestamp=tick["time"],
            previous_close=tick["previous_close"] or quote["previous_close"],
            day_high=max(quote["day_high"], tick["price"]),
            day_low=min(quote["day_low"], tick["price"]),
            day_volume=quote["day_volume"] + tick["volume"],
        )

    async def combine_forever(self) -> None:
        while True:
            await asyncio.sleep(COMBINE_SECONDS)
            if message := self.combiner.take():
                self.hub.broadcast(message)

    # -- Alerts -------------------------------------------------------------------

    def check_alerts(self, symbol: str, price: float, time_ms: int) -> None:
        for alert in self.alerts.check(symbol, price, time_ms):
            log.info("Alert: %s reached %s.", symbol, price)
            self.hub.broadcast({"type": "alert", "alert": alert})
            # The browser hears about it first; the database write must not delay that.
            task = asyncio.create_task(self.store_trigger(alert))
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)

    async def store_trigger(self, alert: dict[str, Any]) -> None:
        query = "UPDATE price_alerts SET triggered_at = to_timestamp(%s / 1000.0), triggered_price = %s WHERE id = %s"
        while True:
            try:
                async with self.pool.connection() as connection:
                    await connection.execute(query, (alert["triggered_at"], alert["triggered_price"], alert["id"]))
                return
            except Exception as exc:  # noqa: BLE001
                log.warning("Could not store a triggered alert: %s. Retrying.", exc)
                await asyncio.sleep(2)

    async def load_alerts(self) -> None:
        if self.alerts_ready:
            return
        async with self.pool.connection() as connection:
            await connection.execute(Alerts.TABLE)
        self.alerts.load(await self.rows("SELECT * FROM price_alerts ORDER BY id"))
        self.alerts_ready = True

    async def add_alert(self, symbol: str, price: float) -> dict[str, Any]:
        is_above = price > self.quotes[symbol]["latest_price"]
        (row,) = await self.rows(
            "INSERT INTO price_alerts (symbol, price, is_above) VALUES (%s, %s, %s) RETURNING *",
            (symbol, price, is_above),
        )
        self.alerts.add(row)
        return row

    async def remove_alert(self, alert_id: int) -> None:
        async with self.pool.connection() as connection:
            await connection.execute("DELETE FROM price_alerts WHERE id = %s", (alert_id,))
        self.alerts.remove(alert_id)

    # -- PostgreSQL ---------------------------------------------------------------

    async def rows(self, query: str, params: tuple = ()) -> list[dict[str, Any]]:
        async with self.pool.connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, params)
            return [plain(row) for row in await cursor.fetchall()]

    async def bars(self, query: str, symbol: str) -> list[tuple]:
        async with self.pool.connection() as connection, connection.cursor() as cursor:
            await cursor.execute(query, (symbol,))
            return await cursor.fetchall()

    async def refresh_quotes(self) -> None:
        changed = []
        for quote in await self.rows(QUOTES_SQL, (SYMBOLS,)):
            known = self.quotes.get(quote["symbol"])
            # Kafka may already have delivered something newer than the database holds.
            if known and known["latest_timestamp"] > quote["latest_timestamp"]:
                quote.update({key: known[key] for key in ("latest_price", "latest_timestamp")})
                quote["day_high"] = max(quote["day_high"], quote["latest_price"])
                quote["day_low"] = min(quote["day_low"], quote["latest_price"])
            if quote != known:
                self.quotes[quote["symbol"]] = quote
                changed.append(quote)
                # Catches prices that moved while this service or the stream was down.
                self.check_alerts(quote["symbol"], quote["latest_price"], quote["latest_timestamp"])
        if changed:
            self.hub.broadcast({"type": "quotes", "quotes": changed})

    async def refresh_summary(self) -> None:
        sparks, spikes = await asyncio.gather(self.rows(SPARKS_SQL, (SYMBOLS,)), self.rows(SPIKES_SQL, (SYMBOLS,)))
        sparks = {row["symbol"]: row["closes"] for row in sparks if row["closes"]}
        if sparks != self.sparks or spikes != self.spikes:
            changed = {symbol: closes for symbol, closes in sparks.items() if closes != self.sparks.get(symbol)}
            self.sparks, self.spikes = sparks, spikes
            self.hub.broadcast({"type": "summary", "sparks": changed, "spikes": spikes})

    async def refresh_statistics(self) -> None:
        rows = await self.rows(STATISTICS_SQL, (SYMBOLS,))
        statistics = {row.pop("symbol"): row for row in rows}
        changed = {symbol: row for symbol, row in statistics.items() if row != self.statistics.get(symbol)}
        if changed:
            self.statistics = statistics
            self.hub.broadcast({"type": "statistics", "statistics": changed})

    async def repeat(self, name: str, action, seconds: float) -> None:
        """Runs a refresh forever. Failures are logged once, not on every attempt."""
        failing = False
        while True:
            try:
                await action()
                if failing:
                    log.info("%s recovered.", name)
                failing = False
            except Exception as exc:  # noqa: BLE001
                if not failing:
                    log.warning("%s not available yet: %s", name, str(exc).partition("\n")[0] or repr(exc))
                failing = True
            await asyncio.sleep(1 if failing else min(seconds, LOADING_SECONDS) if self.loading else seconds)

    # -- Other services --------------------------------------------------------------

    async def probe(self, url: str) -> dict[str, Any]:
        try:
            return (await self.http.get(f"{url}/health")).json()
        except (httpx.HTTPError, ValueError):
            return {}

    async def refresh_status(self) -> None:
        producer, consumer = await asyncio.gather(self.probe(PRODUCER_URL), self.probe(CONSUMER_URL))
        backfill = producer.get("backfill") or {}
        self.loading = not backfill.get("complete", False)
        self.status = {
            "type": "status",
            "market": producer.get("market"),
            "feed": {
                "mode": producer.get("feed_mode", "down"),
                "ticks": producer.get("ticks_sent"),
                "symbols": producer.get("symbols"),
                "streaming": producer.get("symbols_streaming"),
                "loaded": backfill.get("loaded"),
                "loading": bool(backfill) and self.loading,
            },
            "kafka": {"ok": self.kafka_ok, "lag": consumer.get("kafka_lag")},
            "warehouse": {
                "ok": consumer.get("status") == "ok",
                "rows": consumer.get("rows_written"),
                "rejected": consumer.get("rejected_messages"),
                "write_ms": consumer.get("write_latency_ms"),
            },
        }
        self.hub.broadcast(self.status)

    async def request_watch(self, symbols: set[str]) -> None:
        if not symbols:
            return
        try:
            await self.http.post(f"{PRODUCER_URL}/watch/{','.join(sorted(symbols))}")
        except httpx.HTTPError:
            pass  # only a priority hint; the symbols are still refreshed in turn

    async def recent_runs(self) -> list[dict[str, Any]] | None:
        """The latest Kestra executions, or None while Kestra is unreachable."""
        try:
            response = await self.http.get(
                f"{KESTRA_URL}/api/v1/main/executions/search",
                params={"size": 12, "page": 1, "sort": "state.startDate:desc"},
                auth=KESTRA_AUTH,
                timeout=5,
            )
            response.raise_for_status()
            return [
                {
                    "id": run["id"],
                    "flow": run["flowId"],
                    "state": run["state"]["current"],
                    "started": epoch_ms(run["state"]["startDate"]),
                    "ended": epoch_ms(run["state"]["endDate"]) if run["state"].get("endDate") else None,
                }
                for run in response.json()["results"]
            ]
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            return None

    async def start_run(self) -> str:
        response = await self.http.post(
            f"{KESTRA_URL}/api/v1/main/executions/{KESTRA_NAMESPACE}/{KESTRA_FLOW}",
            files={"_": ("", b"")},  # Kestra accepts only multipart bodies here
            auth=KESTRA_AUTH,
            timeout=10,
        )
        response.raise_for_status()
        return response.json()["id"]

    # -- Browser ------------------------------------------------------------------------

    def snapshot(self) -> dict[str, Any]:
        return {
            "type": "snapshot",
            "stocks": [[stock.symbol, stock.name, stock.sector] for stock in STOCKS],
            "quotes": list(self.quotes.values()),
            "sparks": self.sparks,
            "spikes": self.spikes,
            "statistics": self.statistics,
            "alerts": list(self.alerts.items.values()),
            "status": self.status,
        }


dashboard: Dashboard


@asynccontextmanager
async def lifespan(_: FastAPI):
    global dashboard
    dashboard = Dashboard()
    await dashboard.pool.open(wait=False)
    reader = Thread(target=dashboard.read_kafka, args=(asyncio.get_running_loop(),), daemon=True)
    reader.start()

    async def keep_watching() -> None:
        await dashboard.request_watch(dashboard.hub.watched)

    tasks = [
        asyncio.create_task(coroutine)
        for coroutine in (
            dashboard.combine_forever(),
            dashboard.repeat("Quotes", dashboard.refresh_quotes, QUOTES_SECONDS),
            dashboard.repeat("Market summary", dashboard.refresh_summary, SUMMARY_SECONDS),
            dashboard.repeat("Statistics", dashboard.refresh_statistics, SUMMARY_SECONDS),
            dashboard.repeat("Alerts", dashboard.load_alerts, SUMMARY_SECONDS),
            dashboard.repeat("Pipeline status", dashboard.refresh_status, STATUS_SECONDS),
            dashboard.repeat("Watch list", keep_watching, WATCH_SECONDS),
        )
    ]
    yield
    dashboard.stop.set()
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.to_thread(reader.join, 5)
    await dashboard.http.aclose()
    await dashboard.pool.close()


app = FastAPI(title="Stock Pipeline Dashboard", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=5)


@app.middleware("http")
async def security_headers(request, call_next):
    response = await call_next(request)
    # Inline styles are needed by the chart library, which positions its own canvases.
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'"
    )
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    if not request.url.path.startswith("/static/vendor/"):
        response.headers["Cache-Control"] = "no-cache"
    return response


@app.get("/health")
async def health() -> JSONResponse:
    ready = bool(dashboard.quotes) and dashboard.kafka_ok
    return JSONResponse(
        {"status": "ok" if ready else "starting", "clients": len(dashboard.hub.clients)},
        status_code=200 if ready else 503,
    )


def tracked(symbol: str) -> str:
    symbol = symbol.upper()
    if symbol not in INDEX:
        raise HTTPException(404, f"{symbol} is not tracked. Add it to STOCKS in .env.")
    return symbol


def from_dashboard(x_requested_with: str = Header(default="")) -> None:
    """Browsers do not let other sites add this header, so they cannot change anything here."""
    if x_requested_with != "dashboard":
        raise HTTPException(403, "Missing X-Requested-With header.")


async def history(query: str, symbol: str) -> JSONResponse:
    if dashboard.loading:
        # Opening a stock during the first load moves it to the front of the queue.
        await dashboard.request_watch({symbol})
    try:
        rows = await dashboard.bars(query, symbol)
    except Exception as exc:  # noqa: BLE001
        log.warning("Bars for %s are unavailable: %r", symbol, exc)
        raise HTTPException(503, "Price history is not ready yet.") from exc
    return JSONResponse({"symbol": symbol, "bars": rows})


@app.get("/api/bars/{symbol}")
async def minute_bars(symbol: str = Depends(tracked)) -> JSONResponse:
    return await history(BARS_SQL, symbol)


@app.get("/api/daily/{symbol}")
async def daily_bars(symbol: str = Depends(tracked)) -> JSONResponse:
    return await history(DAILY_SQL, symbol)


@app.post("/api/alerts", status_code=201, dependencies=[Depends(from_dashboard)])
async def add_alert(alert: NewAlert) -> dict[str, Any]:
    symbol = tracked(alert.symbol)
    price = round(alert.price, 2)
    if not dashboard.alerts_ready or symbol not in dashboard.quotes:
        raise HTTPException(503, "Prices are still loading. Try again in a moment.")
    if price == dashboard.quotes[symbol]["latest_price"] or price <= 0:
        raise HTTPException(422, "Choose a price different from the current one.")
    if len(dashboard.alerts.items) >= MAX_ALERTS:
        raise HTTPException(409, f"There are already {MAX_ALERTS} alerts. Remove some first.")
    try:
        row = await dashboard.add_alert(symbol, price)
    except Exception as exc:  # noqa: BLE001
        log.warning("Could not store an alert: %r", exc)
        raise HTTPException(503, "The alert could not be saved.") from exc
    dashboard.hub.broadcast({"type": "alerts", "alerts": list(dashboard.alerts.items.values())})
    return row


@app.delete("/api/alerts/{alert_id}", status_code=204, dependencies=[Depends(from_dashboard)])
async def remove_alert(alert_id: int) -> None:
    try:
        await dashboard.remove_alert(alert_id)
    except Exception as exc:  # noqa: BLE001
        log.warning("Could not remove an alert: %r", exc)
        raise HTTPException(503, "The alert could not be removed.") from exc
    dashboard.hub.broadcast({"type": "alerts", "alerts": list(dashboard.alerts.items.values())})


@app.get("/api/pipeline")
async def pipeline() -> dict[str, Any]:
    try:
        metrics, storage, runs = await asyncio.gather(
            dashboard.rows(METRICS_SQL), dashboard.rows(STORAGE_SQL), dashboard.recent_runs()
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("Pipeline details are unavailable: %r", exc)
        raise HTTPException(503, "Pipeline details are not ready yet.") from exc
    return {"metrics": metrics, "storage": storage[0], "runs": runs}


@app.post("/api/pipeline/run", status_code=202, dependencies=[Depends(from_dashboard)])
async def run_pipeline() -> dict[str, str]:
    try:
        return {"id": await dashboard.start_run()}
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        log.warning("Could not start a pipeline run: %r", exc)
        raise HTTPException(502, "Kestra did not accept the run. It may still be starting.") from exc


@app.websocket("/ws")
async def live(socket: WebSocket) -> None:
    await socket.accept()
    client = dashboard.hub.join()

    async def send() -> None:
        await socket.send_json(dashboard.snapshot())
        while (text := await client.queue.get()) is not None:
            await socket.send_text(text)
        await socket.close(code=1013)

    async def receive() -> None:
        while True:
            try:
                message = json.loads((await socket.receive_text())[:500])
                if "ping" in message:
                    client.queue.put_nowait(json.dumps({"type": "pong", "id": float(message["ping"])}))
                if "watch" in message:
                    wanted = frozenset(str(symbol) for symbol in message["watch"][:MAX_WATCHED])
                    client.watching = wanted & INDEX.keys()
                    await dashboard.request_watch(set(client.watching))
            except (ValueError, TypeError, asyncio.QueueFull):
                continue

    tasks = [asyncio.create_task(send()), asyncio.create_task(receive())]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        dashboard.hub.leave(client)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


app.mount("/static", StaticFiles(directory=STATIC), name="static")
