from datetime import datetime, timezone

import pandas as pd
import pytest

import producer
from producer import BarSchedule, ReferenceClose, SentBars, TickNormalizer, bars_from_history, market_status


def at(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


def message(price, second=0, day_volume=None, symbol="AAPL"):
    seconds = at("2026-12-11T15:00:00").timestamp() + second
    result = {"id": symbol, "price": price, "time": str(int(seconds * 1000))}
    if day_volume is not None:
        result["day_volume"] = str(day_volume)
    return result


def test_tick_keeps_the_time_of_the_trade():
    tick = TickNormalizer().normalize(message(190.129))
    assert tick["timestamp"] == "2026-12-11T15:00:00.000Z"
    assert tick["price"] == 190.13


def test_repeated_price_is_not_a_new_event():
    normalizer = TickNormalizer()
    assert normalizer.normalize(message(190))
    assert normalizer.normalize(message(190)) is None


def test_trades_within_one_second_stay_distinct_and_ordered():
    normalizer = TickNormalizer()
    times = [normalizer.normalize(message(price))["timestamp"] for price in (190, 191, 192)]
    assert times == sorted(set(times))


def test_late_trade_is_dropped():
    normalizer = TickNormalizer()
    normalizer.normalize(message(190, second=5))
    assert normalizer.normalize(message(189, second=2)) is None


def test_volume_is_the_change_in_daily_total():
    normalizer = TickNormalizer()
    volumes = [
        normalizer.normalize(message(190 + i, i, total))["volume"]
        for i, total in enumerate([1000, 1250, 1250, 40])
    ]
    # The first tick has no reference, and a smaller total marks a new session.
    assert volumes == [0, 250, 0, 0]


@pytest.mark.parametrize("bad", [{}, {"id": "AAPL"}, message(0), message(-1), message("nan"), message(None)])
def test_unusable_messages_are_ignored(bad):
    assert TickNormalizer().normalize(bad) is None


def test_only_completed_whole_minutes_become_bars():
    index = pd.DatetimeIndex(
        ["2026-12-11T15:00:00Z", "2026-12-11T15:01:00Z", "2026-12-11T15:01:27Z"]
    ).tz_convert("America/New_York")
    frame = pd.DataFrame(
        {"Open": 1.0, "High": 3.0, "Low": 0.5, "Close": 2.0, "Volume": 10.0}, index=index
    )
    bars = bars_from_history("AAPL", frame, now=at("2026-12-11T15:01:30"))
    assert [bar["timestamp"] for bar in bars] == ["2026-12-11T15:00:59.999Z"]
    assert (bars[0]["open"], bars[0]["high"], bars[0]["low"], bars[0]["price"]) == (1.0, 3.0, 0.5, 2.0)


@pytest.mark.parametrize(
    ("moment", "session"),
    [
        ("2026-12-11T08:59:00", "closed"),
        ("2026-12-11T09:00:00", "pre"),
        ("2026-12-11T14:30:00", "regular"),
        ("2026-12-11T20:59:00", "regular"),
        ("2026-12-11T21:00:00", "post"),
        ("2026-12-12T01:00:00", "closed"),
        ("2026-12-13T15:00:00", "closed"),  # Sunday
        ("2026-12-25T15:00:00", "closed"),  # Christmas
        ("2026-12-24T18:30:00", "post"),  # early close at 1 PM on Christmas Eve
    ],
)
def test_market_sessions(moment, session):
    assert market_status(at(moment))["session"] == session


def test_next_open_skips_the_weekend():
    assert market_status(at("2026-12-12T15:00:00"))["next_open"] == "2026-12-14T14:30:00.000Z"


def test_universe_keyword_expands_without_duplicates(tmp_path, monkeypatch):
    file = tmp_path / "universe.csv"
    file.write_text("symbol,name,sector\nAAPL,Apple,Tech\nMSFT,Microsoft,Tech\n", encoding="utf-8")
    monkeypatch.setattr(producer, "UNIVERSE_FILE", file)
    assert producer.load_symbols("msft, SP500,BTC-USD") == ["MSFT", "AAPL", "BTC-USD"]


def test_reference_close_moves_on_after_the_session():
    friday = at("2026-12-11T00:00:00").date()
    monday = at("2026-12-14T00:00:00").date()
    reference = ReferenceClose(session=friday, previous_close=100.0, last_close=101.0)
    assert reference.before(friday) == 100.0
    assert reference.before(monday) == 101.0
    assert ReferenceClose(session=friday, previous_close=100.0, last_close=None).before(monday) is None


def test_only_new_or_revised_bars_are_sent_again():
    sent = SentBars()
    prices = {"price": 1.0, "open": 1.0, "high": 1.0, "low": 1.0}
    bar = {"symbol": "AAPL", "timestamp": "2026-12-11T15:00:59.999Z", "volume": 10, **prices}
    assert sent.select_new([bar]) == [bar]
    assert sent.select_new([bar]) == []
    revised = {**bar, "volume": 12}
    assert sent.select_new([revised]) == [revised]


def test_watched_symbols_are_loaded_first():
    now = at("2026-12-11T15:00:00")
    schedule = BarSchedule(["A", "B", "C"], backfill_days=5)
    schedule.watch("C", now)
    assert schedule.next(now, "regular")[0] == "C"


def daily_frame(*days: str) -> pd.DataFrame:
    index = pd.DatetimeIndex(days).tz_localize("America/New_York")
    return pd.DataFrame({"Open": 1.0, "High": 3.0, "Low": 0.5, "Close": 2.0, "Volume": 10.0}, index=index)


@pytest.mark.parametrize(
    ("symbol", "now", "newest"),
    [
        ("AAPL", "2026-12-11T18:00:00", "2026-12-10"),  # Friday, market open
        ("AAPL", "2026-12-11T23:00:00", "2026-12-10"),  # extended hours still running
        ("AAPL", "2026-12-12T01:30:00", "2026-12-11"),
        ("BTC-USD", "2026-12-11T18:00:00", "2026-12-10"),  # crypto days follow UTC
    ],
)
def test_daily_history_leaves_out_the_day_in_progress(symbol, now, newest):
    events = producer.daily_from_history(symbol, daily_frame("2026-12-09", "2026-12-10", "2026-12-11"), at(now))
    assert events[-1]["timestamp"] == f"{newest}T00:00:00.000Z"
    assert events[-1]["type"] == "daily"


def test_daily_history_skips_days_without_a_close():
    frame = daily_frame("2026-12-08", "2026-12-09")
    frame.iloc[0, frame.columns.get_loc("Close")] = float("nan")
    events = producer.daily_from_history("AAPL", frame, at("2026-12-13T15:00:00"))
    assert [event["timestamp"][:10] for event in events] == ["2026-12-09"]


def test_history_loads_in_order_of_usefulness():
    now = at("2026-12-13T15:00:00")
    schedule = BarSchedule(["A", "B"], backfill_days=5)
    order = []
    while (job := schedule.next(now, "closed")) is not None:
        order.append(job)
        schedule.finished(*job, now)
    assert order == [("A", "1d"), ("B", "1d"), ("A", "5d"), ("B", "5d"), ("A", "daily"), ("B", "daily")]
    assert not schedule.loading


def test_daily_history_is_fetched_once_after_each_session():
    schedule = BarSchedule(["A"], backfill_days=5)
    schedule.finished("A", "daily", at("2026-12-11T15:00:00"))
    assert not schedule.is_daily_due("A", at("2026-12-11T20:00:00"))
    assert schedule.is_daily_due("A", at("2026-12-12T02:00:00"))
    schedule.finished("A", "daily", at("2026-12-12T02:00:00"))
    assert not schedule.is_daily_due("A", at("2026-12-13T15:00:00"))
