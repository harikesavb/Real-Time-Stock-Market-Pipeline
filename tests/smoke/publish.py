"""Publishes made-up events to Kafka. Runs inside the producer image; see smoke.py."""

import sys
from datetime import timedelta

from confluent_kafka import Producer

from producer import (
    KAFKA_BARS_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_DAILY_TOPIC,
    KAFKA_TOPIC,
    StockProducer,
    iso,
    utc_now,
    wait_for_kafka,
)

SYMBOLS = ("AAPL", "MSFT", "^GSPC")


def event(kind: str, symbol: str, stamp: str, price: float) -> dict:
    result = {"type": kind, "symbol": symbol, "price": price, "volume": 100, "timestamp": stamp}
    if kind != "tick":
        result.update(open=price, high=price + 1, low=price - 1)
    return result


def publish_history(source: StockProducer) -> None:
    now = utc_now().replace(second=0, microsecond=0)
    for symbol in SYMBOLS:
        for minutes in range(90, 1, -1):
            stamp = iso(now - timedelta(minutes=minutes, milliseconds=-59_999))
            source.publish(KAFKA_BARS_TOPIC, event("bar", symbol, stamp, 100.0), live=False)
        for days in range(400, 1, -1):
            stamp = f"{(now - timedelta(days=days)).date().isoformat()}T00:00:00.000Z"
            source.publish(KAFKA_DAILY_TOPIC, event("daily", symbol, stamp, 80.0), live=False)


source = StockProducer.__new__(StockProducer)  # only publish() is needed, not the Yahoo clients
source.kafka = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "enable.idempotence": True})
source.delivery_errors = 0
if sys.argv[1:] == ["history"]:
    wait_for_kafka()
    publish_history(source)
else:
    source.publish(KAFKA_TOPIC, event("tick", "AAPL", iso(utc_now()), float(sys.argv[1])), live=True)
source.kafka.flush(30)
sys.exit(1 if source.delivery_errors else 0)
