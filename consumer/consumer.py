"""Persists stock events from Kafka into PostgreSQL.

Trades go to raw_stock_prices and are folded into raw_minute_bars in the same
statement, so charts read finished minutes instead of adding up trades on demand.
Official bars later replace the minutes that were built from trades.

Events are written in small batches: the first waiting message is handled at once
and anything already queued behind it joins the same transaction. A single live
tick is therefore stored within milliseconds, while a backfill of millions of
bars stays fast.
"""

import json
import logging
import os
import re
import signal
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition
from confluent_kafka.admin import AdminClient
from psycopg import sql

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [consumer] %(message)s",
)
log = logging.getLogger("consumer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock_prices")
KAFKA_BARS_TOPIC = os.getenv("KAFKA_BARS_TOPIC", "stock_bars")
KAFKA_DAILY_TOPIC = os.getenv("KAFKA_DAILY_TOPIC", "stock_daily")
TOPICS = [KAFKA_TOPIC, KAFKA_BARS_TOPIC, KAFKA_DAILY_TOPIC]
CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "stock-price-postgres-writer")
POSTGRES = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "stocks"),
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "admin"),
}
HEALTH_PORT = int(os.getenv("CONSUMER_HEALTH_PORT", "8081"))
# Individual trades can add up to gigabytes a day, so they are kept briefly. Minute
# bars are small and stay longer.
TRADE_RETENTION_DAYS = int(os.getenv("TRADE_RETENTION_DAYS", "3"))
BAR_RETENTION_DAYS = int(os.getenv("BAR_RETENTION_DAYS", "30"))
MAX_BATCH_SIZE = 2000
CLEANUP_SECONDS = 3600
REPORT_SECONDS = 60
DB_PING_SECONDS = 10
# The loop wakes at least once a second; silence beyond this means it is stuck.
LOOP_TIMEOUT_SECONDS = 30

SCHEMA_STATEMENTS = (
    # PostgreSQL requires the partition key to be part of every unique constraint on
    # a partitioned table, hence the identity column plus composite keys.
    """
    CREATE TABLE IF NOT EXISTS raw_stock_prices (
        id BIGINT GENERATED ALWAYS AS IDENTITY,
        symbol VARCHAR(10) NOT NULL,
        price NUMERIC(10, 2) NOT NULL,
        volume BIGINT NOT NULL,
        event_timestamp TIMESTAMPTZ NOT NULL,
        ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (event_timestamp, id),
        UNIQUE (symbol, event_timestamp)
    ) PARTITION BY RANGE (event_timestamp)
    """,
    # Added after the first release; existing databases pick it up here.
    "ALTER TABLE raw_stock_prices ADD COLUMN IF NOT EXISTS previous_close NUMERIC(10, 2)",
    # Superseded by the UNIQUE (symbol, event_timestamp) index.
    "DROP INDEX IF EXISTS idx_raw_stock_prices_symbol",
    """
    CREATE TABLE IF NOT EXISTS raw_minute_bars (
        symbol VARCHAR(10) NOT NULL,
        bar_start TIMESTAMPTZ NOT NULL,
        open NUMERIC(10, 2) NOT NULL,
        high NUMERIC(10, 2) NOT NULL,
        low NUMERIC(10, 2) NOT NULL,
        close NUMERIC(10, 2) NOT NULL,
        volume BIGINT NOT NULL,
        previous_close NUMERIC(10, 2),
        is_official BOOLEAN NOT NULL,
        last_event_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (symbol, bar_start)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_daily_bars (
        symbol VARCHAR(10) NOT NULL,
        day DATE NOT NULL,
        open NUMERIC(10, 2) NOT NULL,
        high NUMERIC(10, 2) NOT NULL,
        low NUMERIC(10, 2) NOT NULL,
        close NUMERIC(10, 2) NOT NULL,
        volume BIGINT NOT NULL,
        PRIMARY KEY (symbol, day)
    )
    """,
    # One row a minute about the pipeline itself, shown on the dashboard.
    """
    CREATE TABLE IF NOT EXISTS pipeline_metrics (
        minute TIMESTAMPTZ PRIMARY KEY,
        trades BIGINT NOT NULL DEFAULT 0,
        bars BIGINT NOT NULL DEFAULT 0,
        feed_ms_p50 INTEGER,
        feed_ms_p95 INTEGER,
        write_ms_p50 INTEGER,
        write_ms_p95 INTEGER
    )
    """,
)

# Only trades that were not stored before reach the bar, so replaying Kafka messages
# after a crash cannot count any volume twice.
STORE_TRADES = """
    WITH stored AS (
        INSERT INTO raw_stock_prices (symbol, price, volume, event_timestamp, previous_close)
        SELECT * FROM unnest(
            %(symbol)s::text[], %(price)s::numeric[], %(volume)s::bigint[],
            %(timestamp)s::timestamptz[], %(previous_close)s::numeric[]
        )
        ON CONFLICT (symbol, event_timestamp) DO NOTHING
        RETURNING symbol, price, volume, event_timestamp, previous_close
    )
    INSERT INTO raw_minute_bars AS bar
        (symbol, bar_start, open, high, low, close, volume, previous_close, is_official, last_event_at)
    SELECT
        symbol,
        date_trunc('minute', event_timestamp),
        (array_agg(price ORDER BY event_timestamp))[1],
        max(price),
        min(price),
        (array_agg(price ORDER BY event_timestamp DESC))[1],
        sum(volume),
        (array_agg(previous_close ORDER BY event_timestamp DESC))[1],
        false,
        max(event_timestamp)
    FROM stored
    GROUP BY 1, 2
    ON CONFLICT (symbol, bar_start) DO UPDATE SET
        high = greatest(bar.high, EXCLUDED.high),
        low = least(bar.low, EXCLUDED.low),
        close = CASE WHEN EXCLUDED.last_event_at >= bar.last_event_at THEN EXCLUDED.close ELSE bar.close END,
        volume = bar.volume + EXCLUDED.volume,
        previous_close = COALESCE(EXCLUDED.previous_close, bar.previous_close),
        last_event_at = greatest(bar.last_event_at, EXCLUDED.last_event_at)
    WHERE NOT bar.is_official
"""

STORE_BARS = """
    INSERT INTO raw_minute_bars AS bar
        (symbol, bar_start, open, high, low, close, volume, previous_close, is_official, last_event_at)
    SELECT symbol, date_trunc('minute', stamp), open, high, low, close, volume, previous_close, true, stamp
    FROM unnest(
        %(symbol)s::text[], %(timestamp)s::timestamptz[], %(open)s::numeric[], %(high)s::numeric[],
        %(low)s::numeric[], %(price)s::numeric[], %(volume)s::bigint[], %(previous_close)s::numeric[]
    ) AS incoming (symbol, stamp, open, high, low, close, volume, previous_close)
    ON CONFLICT (symbol, bar_start) DO UPDATE SET
        open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        volume = EXCLUDED.volume,
        previous_close = COALESCE(EXCLUDED.previous_close, bar.previous_close),
        is_official = true,
        last_event_at = EXCLUDED.last_event_at
    WHERE NOT bar.is_official
       OR (bar.open, bar.high, bar.low, bar.close, bar.volume)
          IS DISTINCT FROM (EXCLUDED.open, EXCLUDED.high, EXCLUDED.low, EXCLUDED.close, EXCLUDED.volume)
"""

STORE_DAILY = """
    INSERT INTO raw_daily_bars AS bar (symbol, day, open, high, low, close, volume)
    SELECT symbol, stamp::date, open, high, low, close, volume
    FROM unnest(
        %(symbol)s::text[], %(timestamp)s::timestamptz[], %(open)s::numeric[], %(high)s::numeric[],
        %(low)s::numeric[], %(price)s::numeric[], %(volume)s::bigint[]
    ) AS incoming (symbol, stamp, open, high, low, close, volume)
    ON CONFLICT (symbol, day) DO UPDATE SET
        open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        volume = EXCLUDED.volume
    WHERE (bar.open, bar.high, bar.low, bar.close, bar.volume)
          IS DISTINCT FROM (EXCLUDED.open, EXCLUDED.high, EXCLUDED.low, EXCLUDED.close, EXCLUDED.volume)
"""

STORE_METRICS = """
    INSERT INTO pipeline_metrics AS stored
        (minute, trades, bars, feed_ms_p50, feed_ms_p95, write_ms_p50, write_ms_p95)
    VALUES (date_trunc('minute', now()), %s, %s, %s, %s, %s, %s)
    ON CONFLICT (minute) DO UPDATE SET
        trades = stored.trades + EXCLUDED.trades,
        bars = stored.bars + EXCLUDED.bars,
        feed_ms_p50 = COALESCE(EXCLUDED.feed_ms_p50, stored.feed_ms_p50),
        feed_ms_p95 = COALESCE(EXCLUDED.feed_ms_p95, stored.feed_ms_p95),
        write_ms_p50 = COALESCE(EXCLUDED.write_ms_p50, stored.write_ms_p50),
        write_ms_p95 = COALESCE(EXCLUDED.write_ms_p95, stored.write_ms_p95)
"""

STOP = Event()


class State:
    """Thread-safe status shared between the consume loop and the health server."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._values: dict[str, Any] = {
            "db_connected": False,
            "kafka_connected": False,
            "last_message_at": None,
            "rows_written": 0,
            "rejected_messages": 0,
            "kafka_lag": None,
            "write_latency_ms": None,
        }
        self._last_loop = time.monotonic()

    def update(self, **values: Any) -> None:
        with self._lock:
            self._values.update(values)

    def add(self, key: str, amount: int) -> None:
        with self._lock:
            self._values[key] += amount

    def heartbeat(self) -> None:
        self._last_loop = time.monotonic()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            values = dict(self._values)
        stuck = time.monotonic() - self._last_loop > LOOP_TIMEOUT_SECONDS
        ready = values["db_connected"] and values["kafka_connected"] and not stuck
        return {"status": "ok" if ready else "stuck" if stuck else "starting", **values}


STATE = State()


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path != "/health":
            self.send_error(404)
            return
        payload = STATE.snapshot()
        body = json.dumps(payload).encode()
        self.send_response(200 if payload["status"] == "ok" else 503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: Any) -> None:
        return


def start_health_server() -> None:
    server = ThreadingHTTPServer(("", HEALTH_PORT), HealthHandler)
    Thread(target=server.serve_forever, daemon=True).start()
    log.info("Health endpoint is available on port %s.", HEALTH_PORT)


def retry(action, description: str):
    """Runs an action until it succeeds, backing off exponentially."""
    backoff = 1
    while not STOP.is_set():
        try:
            return action()
        except Exception as exc:  # noqa: BLE001
            log.warning("%s is not ready yet (%s). Retrying in %ss.", description, exc, backoff)
            STATE.heartbeat()
            STOP.wait(backoff)
            backoff = min(backoff * 2, LOOP_TIMEOUT_SECONDS // 2)
    raise SystemExit(0)


def day_start(moment: datetime) -> datetime:
    return moment.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)


def milliseconds_between(earlier: datetime, later: datetime) -> int:
    return max(0, round((later - earlier).total_seconds() * 1000))


def percentile(values: list[int], share: float) -> int | None:
    return sorted(values)[min(len(values) - 1, int(len(values) * share))] if values else None


def columns(records: list[dict[str, Any]]) -> dict[str, list]:
    return {key: [record[key] for record in records] for key in records[0]}


# Yahoo repeats the last trade when a stream opens. Its age says nothing about the delay.
REPLAY_MS = 300_000


class Metrics:
    """Collects one minute of throughput and latency figures."""

    def __init__(self) -> None:
        self.started_at = time.monotonic()
        self.trades = 0
        self.bars = 0
        self.feed_ms: list[int] = []
        self.write_ms: list[int] = []

    def record(self, records: list[dict[str, Any]], stored_at: datetime) -> None:
        trades = [record for record in records if record["type"] == "tick"]
        self.trades += len(trades)
        self.bars += len(records) - len(trades)
        # Backfilled bars say nothing about live speed, so only trades are timed.
        for trade in trades:
            if trade["produced_at"]:
                delay = milliseconds_between(trade["timestamp"], trade["produced_at"])
                if delay <= REPLAY_MS:
                    self.feed_ms.append(delay)
                self.write_ms.append(milliseconds_between(trade["produced_at"], stored_at))
        if self.write_ms:
            STATE.update(write_latency_ms=self.write_ms[-1])

    @property
    def is_due(self) -> bool:
        return time.monotonic() - self.started_at >= REPORT_SECONDS

    def row(self) -> tuple:
        return (
            self.trades,
            self.bars,
            percentile(self.feed_ms, 0.5),
            percentile(self.feed_ms, 0.95),
            percentile(self.write_ms, 0.5),
            percentile(self.write_ms, 0.95),
        )


class Warehouse:
    def __init__(self) -> None:
        self.connection = psycopg.connect(**POSTGRES, connect_timeout=10, options="-c timezone=UTC")
        self.partitions: set[datetime] = set()
        with self.connection.transaction():
            # Two instances starting together must not race on the same DDL.
            self.connection.execute("SELECT pg_advisory_xact_lock(7403115)")
            for statement in SCHEMA_STATEMENTS:
                self.connection.execute(statement)
        log.info("Connected to PostgreSQL at %s:%s.", POSTGRES["host"], POSTGRES["port"])

    def ensure_partition(self, moment: datetime) -> None:
        start = day_start(moment)
        if start in self.partitions:
            return
        # The first release used monthly partitions. Where one exists it covers the day.
        (monthly,) = self.connection.execute(
            "SELECT to_regclass(%s)", (f"public.raw_stock_prices_{start:%Y_%m}",)
        ).fetchone()
        if monthly is None:
            self.connection.execute(
                sql.SQL(
                    "CREATE TABLE IF NOT EXISTS {name} PARTITION OF raw_stock_prices "
                    "FOR VALUES FROM ({start}) TO ({end})"
                ).format(
                    name=sql.Identifier(f"raw_stock_prices_{start:%Y_%m_%d}"),
                    start=sql.Literal(start),
                    end=sql.Literal(start + timedelta(days=1)),
                )
            )
        self.partitions.add(start)

    def write(self, records: list[dict[str, Any]]) -> None:
        trades = [record for record in records if record["type"] == "tick"]
        bars = deduplicate([record for record in records if record["type"] == "bar"])
        days = deduplicate([record for record in records if record["type"] == "daily"])
        try:
            with self.connection.transaction():
                if trades:
                    for day in {day_start(trade["timestamp"]) for trade in trades}:
                        self.ensure_partition(day)
                    self.connection.execute(STORE_TRADES, columns(trades))
                if bars:
                    self.connection.execute(STORE_BARS, columns(bars))
                if days:
                    self.connection.execute(STORE_DAILY, columns(days))
        except Exception:
            # A rolled-back transaction also rolls back any partition it created.
            self.partitions.clear()
            raise

    def write_metrics(self, metrics: Metrics) -> None:
        with self.connection.transaction():
            self.connection.execute(STORE_METRICS, metrics.row())

    def clean_up(self) -> None:
        """Drops whole days of old trades, which is instant, and deletes old bars."""
        oldest = day_start(datetime.now(timezone.utc)) - timedelta(days=TRADE_RETENTION_DAYS)
        with self.connection.transaction():
            names = self.connection.execute(
                "SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = 'raw_stock_prices'::regclass"
            ).fetchall()
            for (name,) in names:
                match = re.search(r"_(\d{4}_\d{2}_\d{2})$", name)
                if match and datetime.strptime(match[1], "%Y_%m_%d").replace(tzinfo=timezone.utc) < oldest:
                    self.connection.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier(name)))
                    log.info("Dropped trades older than %s days (%s).", TRADE_RETENTION_DAYS, name)
            for table, column in (("raw_minute_bars", "bar_start"), ("pipeline_metrics", "minute")):
                self.connection.execute(
                    sql.SQL("DELETE FROM {} WHERE {} < now() - make_interval(days => %s)").format(
                        sql.Identifier(table), sql.Identifier(column)
                    ),
                    (BAR_RETENTION_DAYS,),
                )
        self.partitions.clear()

    def ping(self) -> None:
        with self.connection.transaction():
            self.connection.execute("SELECT 1")

    def close(self) -> None:
        self.connection.close()


def parse_time(value: str) -> datetime:
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return moment.astimezone(timezone.utc)


def parse_message(value: bytes) -> dict[str, Any]:
    """Validates an event. Raises ValueError, KeyError or TypeError when malformed."""
    payload = json.loads(value)
    symbol = str(payload["symbol"]).strip().upper()
    if not 1 <= len(symbol) <= 10:
        raise ValueError(f"invalid symbol {symbol!r}")

    price = round(float(payload["price"]), 2)
    if not 0 < price < 100_000_000:
        raise ValueError(f"invalid price {price}")
    volume = int(payload["volume"])
    if volume < 0:
        raise ValueError(f"invalid volume {volume}")
    event_type = payload.get("type", "tick")
    if event_type not in ("tick", "bar", "daily"):
        raise ValueError(f"unknown event type {event_type!r}")

    previous_close = payload.get("previous_close")
    produced_at = payload.get("produced_at")
    record = {
        "type": event_type,
        "symbol": symbol,
        "price": price,
        "volume": volume,
        "timestamp": parse_time(payload["timestamp"]),
        "previous_close": round(float(previous_close), 2) if previous_close is not None else None,
        "produced_at": parse_time(produced_at) if produced_at else None,
    }
    if event_type != "tick":
        record.update({key: round(float(payload[key]), 2) for key in ("open", "high", "low")})
        if not record["low"] <= min(record["open"], price) <= max(record["open"], price) <= record["high"]:
            raise ValueError("bar range does not contain its open and close")
    return record


def deduplicate(bars: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keeps the newest revision when a batch holds the same bar more than once."""
    return list({(bar["symbol"], bar["timestamp"]): bar for bar in bars}.values())


def check_topics() -> None:
    existing = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS}).list_topics(timeout=5).topics
    missing = [topic for topic in TOPICS if topic not in existing]
    if missing:
        raise RuntimeError(f"waiting for topics {', '.join(missing)}")


def build_consumer() -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": CONSUMER_GROUP_ID,
            "client.id": "stock-postgres-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(TOPICS)
    return consumer


def next_batch(consumer: Consumer) -> list[Message]:
    """Waits for one message, then takes whatever is already queued behind it."""
    batch = []
    message = consumer.poll(1.0)
    while message is not None:
        error = message.error()
        if error is None:
            batch.append(message)
        elif error.code() != KafkaError._PARTITION_EOF:
            raise KafkaException(error)
        if len(batch) >= MAX_BATCH_SIZE:
            break
        message = consumer.poll(0)
    return batch


def measure_lag(consumer: Consumer, offsets: dict[tuple[str, int], int]) -> int:
    lag = 0
    for (topic, partition), next_offset in offsets.items():
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), cached=True)
        lag += max(0, high - next_offset)
    return lag


def process_batch(consumer: Consumer, warehouse: Warehouse, batch: list[Message], metrics: Metrics) -> None:
    records = []
    for message in batch:
        try:
            records.append(parse_message(message.value()))
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            # Retrying can never fix a malformed event, and crashing on it would block
            # everything queued behind it. Record it and move on.
            STATE.add("rejected_messages", 1)
            log.error("Rejected message at %s offset %s: %r", message.topic(), message.offset(), exc)

    if records:
        warehouse.write(records)
        metrics.record(records, datetime.now(timezone.utc))
        STATE.add("rows_written", len(records))
        STATE.update(last_message_at=records[-1]["timestamp"].isoformat())

    # Offsets move only after the rows are safe in PostgreSQL.
    offsets = {(message.topic(), message.partition()): message.offset() + 1 for message in batch}
    consumer.commit(
        offsets=[TopicPartition(topic, partition, offset) for (topic, partition), offset in offsets.items()],
        asynchronous=False,
    )
    STATE.update(kafka_lag=measure_lag(consumer, offsets))


def consume_until_failure() -> None:
    warehouse = retry(Warehouse, "PostgreSQL")
    consumer = None
    try:
        STATE.update(db_connected=True)
        retry(check_topics, "Kafka")
        consumer = build_consumer()
        STATE.update(kafka_connected=True)
        warehouse.clean_up()
        last_cleanup = last_contact = time.monotonic()
        metrics = Metrics()
        while not STOP.is_set():
            STATE.heartbeat()
            batch = next_batch(consumer)
            now = time.monotonic()
            if batch:
                process_batch(consumer, warehouse, batch, metrics)
                last_contact = now
            elif now - last_contact > DB_PING_SECONDS:
                # Without this, a dead database goes unnoticed while the market is quiet.
                warehouse.ping()
                last_contact = now
            if metrics.is_due:
                warehouse.write_metrics(metrics)
                log.info("Stored %s trades and %s bars in the last minute.", metrics.trades, metrics.bars)
                metrics = Metrics()
            if now - last_cleanup > CLEANUP_SECONDS:
                warehouse.clean_up()
                last_cleanup = now
    finally:
        STATE.update(db_connected=False, kafka_connected=False)
        if consumer is not None:
            consumer.close()
        warehouse.close()


def main() -> None:
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: STOP.set())
    start_health_server()
    while not STOP.is_set():
        try:
            consume_until_failure()
        except Exception as exc:  # noqa: BLE001
            log.exception("Consumer loop failed: %s", exc)
            STOP.wait(2)
    log.info("Consumer stopped cleanly.")


if __name__ == "__main__":
    main()
