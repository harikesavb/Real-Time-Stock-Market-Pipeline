import json
from datetime import datetime, timezone

import pytest

import consumer

VALID = {"symbol": "aapl", "price": 190.129, "volume": 5, "timestamp": "2026-12-11T15:00:00Z"}


def encode(**changes) -> bytes:
    return json.dumps({**VALID, **changes}).encode()


def test_parse_normalizes_fields():
    record = consumer.parse_message(encode())
    assert record["symbol"] == "AAPL"
    assert record["price"] == 190.13
    assert record["type"] == "tick"
    assert record["timestamp"] == datetime(2026, 12, 11, 15, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "payload",
    [
        b"not json",
        b"[]",
        b"null",
        encode(price=0),
        encode(price="NaN"),
        encode(price=None),
        encode(volume=-1),
        encode(symbol=""),
        encode(symbol="TOO-LONG-SYMBOL"),
        encode(timestamp="2026-12-11T15:00:00"),
        encode(type="unknown"),
    ],
)
def test_malformed_events_raise_the_handled_errors(payload):
    with pytest.raises((ValueError, KeyError, TypeError, AttributeError)):
        consumer.parse_message(payload)


class FakeMessage:
    def __init__(self, value, offset):
        self._value, self._offset = value, offset

    def value(self):
        return self._value

    def offset(self):
        return self._offset

    def topic(self):
        return "stock_prices"

    def partition(self):
        return 0


class FakeConsumer:
    committed = None

    def commit(self, offsets, asynchronous):
        self.committed = [(o.partition, o.offset) for o in offsets]

    def get_watermark_offsets(self, _, cached):
        return 0, 10


class FakeWarehouse:
    def __init__(self, fail=False):
        self.rows, self.fail = [], fail

    def write(self, records):
        if self.fail:
            raise ConnectionError("database is down")
        self.rows += records
        return len(records)


def test_poison_message_does_not_block_the_queue():
    kafka, warehouse = FakeConsumer(), FakeWarehouse()
    batch = [FakeMessage(encode(), 4), FakeMessage(b"garbage", 5), FakeMessage(encode(symbol="MSFT"), 6)]
    consumer.process_batch(kafka, warehouse, batch, consumer.Metrics())
    assert [row["symbol"] for row in warehouse.rows] == ["AAPL", "MSFT"]
    assert kafka.committed == [(0, 7)]


def test_offsets_are_not_committed_when_the_write_fails():
    kafka = FakeConsumer()
    with pytest.raises(ConnectionError):
        consumer.process_batch(kafka, FakeWarehouse(fail=True), [FakeMessage(encode(), 4)], consumer.Metrics())
    assert kafka.committed is None


BAR = {"type": "bar", "open": 190, "high": 191, "low": 189}


def test_newest_bar_revision_wins_within_a_batch():
    first = consumer.parse_message(encode(**BAR, volume=1))
    revised = consumer.parse_message(encode(**BAR, volume=2))
    assert consumer.deduplicate([first, revised]) == [revised]


def test_bar_whose_range_misses_its_close_is_rejected():
    with pytest.raises(ValueError):
        consumer.parse_message(encode(**{**BAR, "high": 190}))


def test_replayed_trades_do_not_distort_the_delay():
    metrics = consumer.Metrics()
    stored_at = datetime(2026, 12, 11, 15, 0, 3, tzinfo=timezone.utc)
    live = consumer.parse_message(encode(produced_at="2026-12-11T15:00:02Z"))
    replayed = consumer.parse_message(encode(timestamp="2026-12-10T15:00:00Z", produced_at="2026-12-11T15:00:02Z"))
    metrics.record([live, replayed], stored_at)
    assert metrics.row() == (2, 0, 2000, 2000, 1000, 1000)
