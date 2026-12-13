"""Streams live market data from Yahoo Finance into Kafka.

Three sources feed three topics:

* ticks - pushed by Yahoo's WebSocket the moment a trade is reported. This is
  what makes the pipeline real-time.
* bars  - official one-minute OHLCV bars, fetched over REST at a controlled rate.
  They backfill recent history and correct the minute totals built from ticks.
* daily - five years of finished trading days, for long-term charts and yearly figures.

Every event carries the time the trade happened, never the time it was fetched,
so a closed market produces no new events instead of repeating the last price.
"""

import asyncio
import base64
import csv
import json
import logging
import os
import signal
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from typing import Any
from urllib.parse import unquote
from zoneinfo import ZoneInfo

import exchange_calendars
import pandas as pd
import yfinance as yf
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from google.protobuf.json_format import MessageToDict
from websockets.asyncio.client import connect
from yfinance.exceptions import YFRateLimitError
from yfinance.pricing_pb2 import PricingData

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [producer] %(message)s",
)
log = logging.getLogger("producer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock_prices")
KAFKA_BARS_TOPIC = os.getenv("KAFKA_BARS_TOPIC", "stock_bars")
KAFKA_DAILY_TOPIC = os.getenv("KAFKA_DAILY_TOPIC", "stock_daily")
UNIVERSE_FILE = Path(os.getenv("UNIVERSE_FILE", "/app/stock_universe.csv"))


def load_symbols(setting: str) -> list[str]:
    """Expands STOCKS. The word SP500 stands for every company in the universe file."""
    symbols: list[str] = []
    for item in setting.upper().split(","):
        item = item.strip()
        if item == "SP500":
            with UNIVERSE_FILE.open(encoding="utf-8") as file:
                symbols += [row["symbol"] for row in csv.DictReader(file)]
        elif item:
            symbols.append(item)
    return list(dict.fromkeys(symbols))


# Indexes come first, so the market overview fills before the long list of stocks.
STOCKS = load_symbols(f"{os.getenv('INDEXES', '')},{os.getenv('STOCKS', 'AAPL,GOOGL,MSFT,AMZN,TSLA')}")
HEALTH_PORT = int(os.getenv("PRODUCER_HEALTH_PORT", "8082"))
# Yahoo serves at most 8 days of one-minute bars per request.
BACKFILL_DAYS = min(max(int(os.getenv("BACKFILL_DAYS", "5")), 1), 7)
# Yahoo does not publish its request limits. These rates are deliberately modest, and
# a rate-limit response pauses all downloads for a minute.
BACKFILL_REQUESTS_PER_MINUTE = int(os.getenv("BACKFILL_REQUESTS_PER_MINUTE", "240"))
REFRESH_REQUESTS_PER_MINUTE = int(os.getenv("REFRESH_REQUESTS_PER_MINUTE", "60"))
BAR_WORKERS = 8
# Symbols open in a dashboard are refreshed ahead of the rest.
WATCHED_REFRESH_SECONDS = 30
WATCH_EXPIRES_SECONDS = 90
OTHER_REFRESH_SECONDS = 60
# With no tick for this long during regular hours, the stream counts as stalled.
STREAM_STALE_SECONDS = int(os.getenv("STREAM_STALE_SECONDS", "20"))
RESUBSCRIBE_SECONDS = 15
# Yahoo streams only the first 100 symbols of a connection and drops the rest without
# an error. It also ignores any later subscription message that adds symbols.
SYMBOLS_PER_STREAM = 100
MAX_BACKOFF_SECONDS = 60
YAHOO_STREAM_URL = "wss://streamer.finance.yahoo.com/?version=2"

DAILY = "daily"
ONE_MINUTE = timedelta(minutes=1)
EXTENDED_HOURS = timedelta(hours=4)
EXCHANGE_TZ = ZoneInfo("America/New_York")
CALENDAR = exchange_calendars.get_calendar("XNYS")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def exchange_day(stamp: str) -> date:
    return datetime.fromisoformat(stamp).astimezone(EXCHANGE_TZ).date()


def market_status(now: datetime | None = None) -> dict[str, Any]:
    """US equity session for a moment in time, aware of holidays and early closes."""
    moment = pd.Timestamp(now or utc_now())
    today = moment.tz_convert(EXCHANGE_TZ).tz_localize(None).normalize()

    session, ends = "closed", None
    if CALENDAR.is_session(today):
        opens = CALENDAR.session_open(today)
        closes = CALENDAR.session_close(today)
        pre_start = (today + pd.Timedelta(hours=4)).tz_localize(EXCHANGE_TZ)
        # Extended trading runs four hours past the close, early closes included.
        post_end = closes + EXTENDED_HOURS
        if opens <= moment < closes:
            session, ends = "regular", closes
        elif pre_start <= moment < opens:
            session, ends = "pre", opens
        elif closes <= moment < post_end:
            session, ends = "post", post_end

    return {
        "session": session,
        "next_open": iso(CALENDAR.next_open(moment).to_pydatetime()),
        "session_ends": iso(ends.to_pydatetime()) if ends is not None else None,
    }


def last_session_end(now: datetime) -> datetime:
    """When the most recent extended session finished."""
    closes = CALENDAR.previous_close(pd.Timestamp(now) - EXTENDED_HOURS)
    return (closes + EXTENDED_HOURS).to_pydatetime()


def trades_around_the_clock(symbol: str) -> bool:
    """Crypto pairs and currencies. A plain hyphen is a share class, as in BRK-B."""
    return symbol.endswith("-USD") or "=" in symbol


def _number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and abs(number) != float("inf") else None


def decode_stream_message(raw: str | bytes) -> dict[str, Any]:
    pricing = PricingData()
    pricing.ParseFromString(base64.b64decode(json.loads(raw).get("message", "")))
    return MessageToDict(pricing, preserving_proto_field_name=True)


@dataclass
class TickNormalizer:
    """Turns raw Yahoo stream messages into ordered, de-duplicated tick events."""

    last_event: dict[str, datetime] = field(default_factory=dict)
    last_price: dict[str, float] = field(default_factory=dict)
    last_day_volume: dict[str, int] = field(default_factory=dict)

    def normalize(self, message: dict[str, Any]) -> dict[str, Any] | None:
        symbol = str(message.get("id", "")).upper()
        price = _number(message.get("price"))
        raw_time = _number(message.get("time"))
        if not symbol or price is None or price <= 0 or not raw_time:
            return None

        traded_at = datetime.fromtimestamp(raw_time / 1000, tz=timezone.utc)
        price = round(price, 2)

        # Yahoo reports the running daily volume; a tick's own volume is the change.
        # A lower total means a new session (or a rolling window), not negative trade.
        volume = 0
        day_volume = _number(message.get("day_volume"))
        if day_volume is not None:
            previous_volume = self.last_day_volume.get(symbol)
            if previous_volume is not None:
                volume = max(0, int(day_volume) - previous_volume)
            self.last_day_volume[symbol] = int(day_volume)

        previous_event = self.last_event.get(symbol)
        if previous_event is not None:
            if traded_at < previous_event.replace(microsecond=0):
                return None
            if traded_at <= previous_event:
                if price == self.last_price.get(symbol) and volume == 0:
                    return None
                # Stream times have one-second precision. Step by a millisecond so
                # several trades within one second stay distinct and in order.
                traded_at = previous_event + timedelta(milliseconds=1)

        self.last_event[symbol] = traded_at
        self.last_price[symbol] = price
        return {
            "type": "tick",
            "symbol": symbol,
            "price": price,
            "volume": volume,
            "timestamp": iso(traded_at),
        }


def bars_from_history(symbol: str, frame: pd.DataFrame, now: datetime) -> list[dict[str, Any]]:
    """Completed one-minute bars, stamped with the last instant of their minute."""
    if frame.empty:
        return []

    events = []
    columns = ["Open", "High", "Low", "Close", "Volume"]
    for started_at, *values in frame[columns].itertuples(name=None):
        start = started_at.to_pydatetime().astimezone(timezone.utc)
        # Yahoo appends a partial row holding the latest trade; it is not a bar.
        if start.second or start.microsecond or start + ONE_MINUTE > now:
            continue
        opened, high, low, close, volume = map(_number, values)
        if close is None or close <= 0:
            continue
        opened = opened or close
        events.append(
            {
                "type": "bar",
                "symbol": symbol,
                "price": round(close, 2),
                "open": round(opened, 2),
                # Guards against the odd row whose range misses its own open or close.
                "high": round(max(high or close, opened, close), 2),
                "low": round(min(low or close, opened, close), 2),
                "volume": max(0, int(volume or 0)),
                "timestamp": iso(start + ONE_MINUTE - timedelta(milliseconds=1)),
            }
        )
    return events


def daily_from_history(symbol: str, frame: pd.DataFrame, now: datetime) -> list[dict[str, Any]]:
    """Finished trading days. The day in progress is left out because its figures still move."""
    if trades_around_the_clock(symbol):
        newest = now.astimezone(timezone.utc).date() - timedelta(days=1)
    else:
        newest = last_session_end(now).astimezone(EXCHANGE_TZ).date()

    events = []
    for started_at, *values in frame[["Open", "High", "Low", "Close", "Volume"]].itertuples(name=None):
        opened, high, low, close, volume = map(_number, values)
        if started_at.date() > newest or close is None or close <= 0:
            continue
        opened = opened or close
        events.append(
            {
                "type": DAILY,
                "symbol": symbol,
                "price": round(close, 2),
                "open": round(opened, 2),
                "high": round(max(high or close, opened, close), 2),
                "low": round(min(low or close, opened, close), 2),
                "volume": max(0, int(volume or 0)),
                "timestamp": f"{started_at.date().isoformat()}T00:00:00.000Z",
            }
        )
    return events


@dataclass
class ReferenceClose:
    """The prices a day change is measured against, taken from Yahoo's metadata."""

    session: date
    previous_close: float | None
    last_close: float | None  # set once the session has finished

    @classmethod
    def from_metadata(cls, metadata: dict[str, Any]) -> "ReferenceClose | None":
        regular = (metadata.get("currentTradingPeriod") or {}).get("regular") or {}
        if not regular.get("start"):
            return None
        previous = _number(metadata.get("previousClose"))
        last = _number(metadata.get("regularMarketPrice"))
        traded_at = metadata.get("regularMarketTime")
        finished = last is not None and traded_at is not None and traded_at >= regular["end"]
        return cls(
            session=regular["start"].date(),
            previous_close=round(previous, 2) if previous is not None else None,
            last_close=round(last, 2) if finished else None,
        )

    def before(self, day: date) -> float | None:
        """The close preceding a trading day. Covers the first trades of a new session."""
        if day == self.session:
            return self.previous_close
        return self.last_close if day > self.session else None


class SentBars:
    """Remembers which bars went out, without keeping days of them in memory."""

    REVISION_WINDOW = timedelta(minutes=30)

    def __init__(self) -> None:
        self.oldest: str | None = None
        self.newest: str | None = None
        self.recent: dict[str, tuple] = {}

    def select_new(self, bars: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Bars never sent before, plus recent ones that Yahoo has revised since."""
        if not bars:
            return []
        selected = []
        for bar in bars:
            values = (bar["open"], bar["high"], bar["low"], bar["price"], bar["volume"])
            stamp = bar["timestamp"]
            unseen = self.newest is None or stamp > self.newest or stamp < self.oldest
            if unseen or (stamp in self.recent and self.recent[stamp] != values):
                selected.append(bar)
                self.recent[stamp] = values
        self.oldest = min(filter(None, (self.oldest, bars[0]["timestamp"])))
        self.newest = max(filter(None, (self.newest, bars[-1]["timestamp"])))
        cutoff = iso(datetime.fromisoformat(self.newest) - self.REVISION_WINDOW)
        self.recent = {stamp: values for stamp, values in self.recent.items() if stamp > cutoff}
        return selected


class BarSchedule:
    """Decides which symbol to fetch next.

    Order: symbols someone is looking at, then one day of history for everything,
    then the remaining days, then daily history, then routine refreshes while a
    symbol is trading.
    """

    def __init__(self, symbols: list[str], backfill_days: int) -> None:
        self.symbols = symbols
        self.known = set(symbols)
        self.deep_period = f"{backfill_days}d"
        self.fetched_at: dict[str, datetime] = {}
        self.deep: set[str] = set()
        self.daily_at: dict[str, datetime] = {}
        self.active: set[str] = set()
        self.watched: dict[str, datetime] = {}

    def watch(self, symbol: str, now: datetime) -> None:
        if symbol in self.known:
            self.watched[symbol] = now

    @property
    def backfilling(self) -> bool:
        return len(self.deep) < len(self.symbols)

    @property
    def loading(self) -> bool:
        return self.backfilling or len(self.daily_at) < len(self.symbols)

    def is_daily_due(self, symbol: str, now: datetime) -> bool:
        """Daily history is fetched again once a day, which also picks up stock splits."""
        loaded_at = self.daily_at.get(symbol)
        if loaded_at is None:
            return True
        if trades_around_the_clock(symbol):
            return now - loaded_at >= timedelta(days=1)
        return loaded_at < last_session_end(now) + timedelta(minutes=30) <= now

    def is_due(self, symbol: str, now: datetime, session: str, every: int) -> bool:
        fetched_at = self.fetched_at[symbol]
        if session != "closed" or trades_around_the_clock(symbol):
            return now - fetched_at >= timedelta(seconds=every)
        # Closed: one last fetch after the session, then nothing until the next one.
        return fetched_at < last_session_end(now) + timedelta(minutes=2) <= now

    def next(self, now: datetime, session: str) -> tuple[str, str] | None:
        expired = now - timedelta(seconds=WATCH_EXPIRES_SECONDS)
        for symbol, seen in list(self.watched.items()):
            if seen < expired:
                self.watched.pop(symbol, None)
            elif symbol in self.active:
                continue
            elif symbol not in self.deep:
                return symbol, self.deep_period
            elif symbol not in self.daily_at:
                return symbol, DAILY
            elif self.is_due(symbol, now, session, WATCHED_REFRESH_SECONDS):
                return symbol, "1d"

        waiting = [symbol for symbol in self.symbols if symbol not in self.active]
        if self.backfilling:
            for symbol in waiting:
                if symbol not in self.fetched_at:
                    return symbol, "1d"
            for symbol in waiting:
                if symbol not in self.deep:
                    return symbol, self.deep_period
        for symbol in waiting:
            if symbol not in self.daily_at:
                return symbol, DAILY
        due = [symbol for symbol in waiting if self.is_due(symbol, now, session, OTHER_REFRESH_SECONDS)]
        if due:
            return min(due, key=self.fetched_at.__getitem__), "1d"
        return next(((symbol, DAILY) for symbol in waiting if self.is_daily_due(symbol, now)), None)

    def finished(self, symbol: str, period: str, now: datetime) -> None:
        if period == DAILY:
            self.daily_at[symbol] = now
            return
        self.fetched_at[symbol] = now
        if period == self.deep_period:
            self.deep.add(symbol)


class StockProducer:
    def __init__(self) -> None:
        self.kafka = Producer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "client.id": "stock-market-producer",
                "enable.idempotence": True,
                "linger.ms": 0,
                "compression.type": "lz4",
            }
        )
        self.normalizer = TickNormalizer()
        self.schedule = BarSchedule(STOCKS, BACKFILL_DAYS)
        self.sent_bars = {symbol: SentBars() for symbol in STOCKS}
        self.references: dict[str, ReferenceClose] = {}
        self.pool = ThreadPoolExecutor(max_workers=BAR_WORKERS)
        self.started_at = utc_now()
        self.streaming: set[str] = set()
        self.last_tick_at: float | None = None
        self.last_fetch_ok: float | None = None
        self.next_request_at = 0.0
        self.announced: set[str] = set()
        self.ticks_sent = 0
        self.bars_sent = 0
        self.delivery_errors = 0

    # -- Kafka ----------------------------------------------------------------

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.delivery_errors += 1
            log.error("Delivery failed for key=%s: %s", msg.key(), err)

    def publish(self, topic: str, event: dict[str, Any], live: bool) -> None:
        event["produced_at"] = iso(utc_now())
        payload = json.dumps(event, separators=(",", ":"))
        # The header lets live readers skip backfilled events without parsing them.
        headers = [("live", b"1")] if live else None
        while True:
            try:
                self.kafka.produce(
                    topic, key=event["symbol"], value=payload, headers=headers, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                # The local queue is full during a large backfill; let it drain.
                self.kafka.poll(0.1)
        self.kafka.poll(0)

    # -- Live ticks -----------------------------------------------------------

    def previous_close(self, symbol: str, day: date) -> float | None:
        reference = self.references.get(symbol)
        if reference is None:
            return None
        return reference.previous_close if trades_around_the_clock(symbol) else reference.before(day)

    def publish_tick(self, message: dict[str, Any]) -> None:
        event = self.normalizer.normalize(message)
        if event is not None:
            event["previous_close"] = self.previous_close(event["symbol"], exchange_day(event["timestamp"]))
            self.publish(KAFKA_TOPIC, event, live=True)
            self.ticks_sent += 1

    async def stream_once(self, symbols: list[str]) -> None:
        # yfinance's own client never re-opens a dropped socket, so only its message
        # decoder is used here and any disconnect surfaces as an exception.
        async with connect(YAHOO_STREAM_URL, open_timeout=10, ping_interval=15, ping_timeout=15) as socket:
            subscription = json.dumps({"subscribe": symbols})
            await socket.send(subscription)
            self.streaming.update(symbols)
            last_tick_at = subscribed_at = time.monotonic()
            while True:
                try:
                    raw = await asyncio.wait_for(socket.recv(), timeout=1)
                except TimeoutError:
                    raw = None
                now = time.monotonic()
                if raw is not None:
                    self.last_tick_at = last_tick_at = now
                    self.publish_tick(decode_stream_message(raw))
                elif now - last_tick_at > STREAM_STALE_SECONDS and market_status()["session"] == "regular":
                    raise ConnectionError("no ticks during regular trading hours")
                if now - subscribed_at > RESUBSCRIBE_SECONDS:
                    await socket.send(subscription)
                    subscribed_at = now

    async def stream_forever(self, symbols: list[str]) -> None:
        backoff = 1
        label = f"{symbols[0]}..{symbols[-1]}"
        while True:
            opened_at = time.monotonic()
            try:
                await self.stream_once(symbols)
            except Exception as exc:  # noqa: BLE001
                if time.monotonic() - opened_at > MAX_BACKOFF_SECONDS:
                    backoff = 1
                log.warning("Stream %s interrupted (%r). Reconnecting in %ss.", label, exc, backoff)
            finally:
                self.streaming.difference_update(symbols)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)

    def all_streaming(self) -> bool:
        return len(self.streaming) == len(STOCKS)

    # -- One-minute bars --------------------------------------------------------

    @staticmethod
    def fetch_history(symbol: str, period: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        ticker = yf.Ticker(symbol)
        frame = ticker.history(period=period, interval="1m", prepost=True, auto_adjust=False)
        return bars_from_history(symbol, frame, utc_now()), ticker.get_history_metadata() or {}

    @staticmethod
    def fetch_daily(symbol: str) -> list[dict[str, Any]]:
        # Prices are adjusted for splits but not for dividends, to match the live price.
        frame = yf.Ticker(symbol).history(period="5y", interval="1d", auto_adjust=False)
        return daily_from_history(symbol, frame, utc_now()) if not frame.empty else []

    async def publish_daily(self, bars: list[dict[str, Any]]) -> None:
        for count, bar in enumerate(bars, start=1):
            self.publish(KAFKA_DAILY_TOPIC, bar, live=False)
            if count % 200 == 0:
                await asyncio.sleep(0)

    async def publish_history(self, symbol: str, bars: list[dict[str, Any]], metadata: dict[str, Any]) -> None:
        reference = ReferenceClose.from_metadata(metadata)
        known = self.references.get(symbol)
        # A response without a previous close must not erase one already known.
        if reference is not None and (reference.previous_close is not None or known is None):
            self.references[symbol] = reference

        live_after = iso(utc_now() - timedelta(minutes=15))
        for count, bar in enumerate(self.sent_bars[symbol].select_new(bars), start=1):
            bar["previous_close"] = self.previous_close(symbol, exchange_day(bar["timestamp"]))
            self.publish(KAFKA_BARS_TOPIC, bar, live=bar["timestamp"] > live_after)
            self.bars_sent += 1
            if count % 200 == 0:
                # Live ticks share this thread and must not wait for a long backfill.
                await asyncio.sleep(0)

        # While its stream is down, the newest trade still goes out as a tick.
        trade = metadata.get("lastTrade") or {}
        if symbol not in self.streaming and trade.get("Time") is not None:
            self.publish_tick({"id": symbol, "price": trade.get("Price"), "time": trade["Time"].timestamp() * 1000})

    async def wait_for_request_slot(self) -> None:
        """Spaces requests evenly across all workers."""
        hurry = self.schedule.loading or not self.all_streaming()
        rate = BACKFILL_REQUESTS_PER_MINUTE if hurry else REFRESH_REQUESTS_PER_MINUTE
        now = time.monotonic()
        slot = max(now, self.next_request_at)
        self.next_request_at = slot + 60 / rate
        await asyncio.sleep(slot - now)

    def announce_progress(self) -> None:
        """Logs each finished stage of the first load once."""
        for stage, pending in (("Minute", self.schedule.backfilling), ("Daily", self.schedule.loading)):
            if not pending and stage not in self.announced:
                self.announced.add(stage)
                log.info("%s history loaded for %s symbols.", stage, len(STOCKS))

    async def fetch_bars_forever(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            job = self.schedule.next(utc_now(), market_status()["session"])
            if job is None:
                await asyncio.sleep(0.5)
                continue
            symbol, period = job
            self.schedule.active.add(symbol)
            try:
                await self.wait_for_request_slot()
                if period == DAILY:
                    await self.publish_daily(await loop.run_in_executor(self.pool, self.fetch_daily, symbol))
                else:
                    bars, metadata = await loop.run_in_executor(self.pool, self.fetch_history, symbol, period)
                    await self.publish_history(symbol, bars, metadata)
                self.last_fetch_ok = time.monotonic()
                self.schedule.finished(symbol, period, utc_now())
            except YFRateLimitError:
                log.warning("Yahoo is limiting requests. Pausing bar downloads for a minute.")
                self.next_request_at = max(self.next_request_at, time.monotonic() + 60)
            except Exception as exc:  # noqa: BLE001
                # Counted as done, so one delisted symbol cannot hold up the others.
                log.warning("Could not fetch bars for %s: %r", symbol, exc)
                self.schedule.finished(symbol, period, utc_now())
            finally:
                self.schedule.active.discard(symbol)
            self.announce_progress()

    # -- Health -----------------------------------------------------------------

    def health(self) -> dict[str, Any]:
        now = time.monotonic()
        if self.all_streaming():
            mode = "streaming"
        elif self.last_fetch_ok is not None and now - self.last_fetch_ok < 120:
            mode = "polling"
        else:
            mode = "down"
        return {
            "status": "ok" if mode != "down" else "unavailable",
            "feed_mode": mode,
            "symbols": len(STOCKS),
            "symbols_streaming": len(self.streaming),
            "backfill": {"loaded": len(self.schedule.deep), "complete": not self.schedule.backfilling},
            "market": market_status(),
            "seconds_since_tick": round(now - self.last_tick_at, 1) if self.last_tick_at else None,
            "ticks_sent": self.ticks_sent,
            "bars_sent": self.bars_sent,
            "delivery_errors": self.delivery_errors,
            "started_at": iso(self.started_at),
        }

    async def run(self) -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(signum, stop.set)

        batches = [STOCKS[i : i + SYMBOLS_PER_STREAM] for i in range(0, len(STOCKS), SYMBOLS_PER_STREAM)]
        log.info("Opening %s live streams for %s symbols.", len(batches), len(STOCKS))
        tasks = [asyncio.create_task(self.stream_forever(batch)) for batch in batches]
        tasks += [asyncio.create_task(self.fetch_bars_forever()) for _ in range(BAR_WORKERS)]
        stopper = asyncio.create_task(stop.wait())
        try:
            done, _ = await asyncio.wait([*tasks, stopper], return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            log.info("Flushing Kafka messages before exit.")
            self.kafka.flush(10)


def start_health_server(producer: StockProducer) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path != "/health":
                self.send_error(404)
                return
            payload = producer.health()
            body = json.dumps(payload).encode()
            self.send_response(200 if payload["status"] == "ok" else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            """POST /watch/AAPL,MSFT moves those symbols to the front of the queue."""
            if not self.path.startswith("/watch/"):
                self.send_error(404)
                return
            for symbol in unquote(self.path.removeprefix("/watch/")).upper().split(","):
                producer.schedule.watch(symbol, utc_now())
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("", HEALTH_PORT), Handler)
    Thread(target=server.serve_forever, daemon=True).start()
    log.info("Health endpoint is available on port %s.", HEALTH_PORT)


def create_topics(admin: AdminClient) -> None:
    existing = admin.list_topics(timeout=5).topics
    missing = [topic for topic in (KAFKA_TOPIC, KAFKA_BARS_TOPIC, KAFKA_DAILY_TOPIC) if topic not in existing]
    if not missing:
        return
    log.info("Creating Kafka topics: %s.", ", ".join(missing))
    futures = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1) for topic in missing])
    for future in futures.values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise


def wait_for_kafka() -> None:
    backoff = 1
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    while True:
        try:
            create_topics(admin)
            log.info("Connected to Kafka at %s.", KAFKA_BOOTSTRAP_SERVERS)
            return
        except Exception as exc:  # noqa: BLE001
            log.warning("Kafka is not ready yet (%s). Retrying in %ss.", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)


def main() -> None:
    log.info("Starting stock producer for %s symbols.", len(STOCKS))
    cache = Path(tempfile.gettempdir()) / "py-yfinance"
    cache.mkdir(exist_ok=True)
    yf.set_tz_cache_location(str(cache))
    wait_for_kafka()
    producer = StockProducer()
    start_health_server(producer)
    asyncio.run(producer.run())


if __name__ == "__main__":
    main()
