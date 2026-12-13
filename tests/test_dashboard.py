import asyncio

import app

NOW = app.epoch_ms("2026-12-11T15:00:02Z")
TICK = {
    "type": "tick",
    "symbol": "AAPL",
    "price": 190.1,
    "volume": 5,
    "timestamp": "2026-12-11T15:00:00Z",
    "produced_at": "2026-12-11T15:00:01.990Z",
}


def test_tick_reports_feed_and_pipeline_delay_separately():
    wire = app.to_wire(TICK, NOW)
    assert wire["feed_ms"] == 1990
    assert wire["pipeline_ms"] == 10


def test_untracked_symbols_are_not_sent_to_browsers():
    assert app.to_wire({**TICK, "symbol": "OTHER"}, NOW) is None


def test_slow_client_is_dropped_without_affecting_others():
    async def scenario():
        hub = app.Hub()
        slow, fast = hub.join(), hub.join()
        slow.queue = asyncio.Queue(2)
        for number in range(3):
            hub.broadcast({"n": number})
            assert fast.queue.get_nowait() == f'{{"n":{number}}}'
        assert slow.queue.get_nowait() is None  # tells the sender to close the socket
        assert hub.clients == {fast}

    asyncio.run(scenario())


def test_single_trades_reach_only_the_browsers_watching_that_stock():
    async def scenario():
        hub = app.Hub()
        watching, other = hub.join(), hub.join()
        watching.watching = frozenset({"AAPL"})
        hub.broadcast({"n": 1}, symbol="AAPL")
        assert watching.queue.qsize() == 1
        assert other.queue.empty()
        assert hub.watched == {"AAPL"}

    asyncio.run(scenario())


def test_combined_update_keeps_range_and_total_volume():
    combiner = app.Combiner()
    for price, volume in ((190.0, 5), (193.0, 1), (189.0, 2)):
        combiner.add(app.to_wire({**TICK, "price": price, "volume": volume}, NOW))
    message = combiner.take()
    index, price, volume, time, high, low, previous_close = message["items"][0]
    assert (app.SYMBOLS[index], price, volume, high, low) == ("AAPL", 189.0, 8, 193.0, 189.0)
    assert (time, previous_close) == (app.epoch_ms(TICK["timestamp"]), None)
    assert combiner.take() is None


def alert(number, price, is_above, created_at=0):
    return {
        "id": number, "symbol": "AAPL", "price": price, "is_above": is_above,
        "created_at": created_at, "triggered_at": None, "triggered_price": None,
    }


def test_alert_goes_off_once_when_the_price_reaches_it():
    alerts = app.Alerts()
    alerts.load([alert(1, 200.0, is_above=True), alert(2, 180.0, is_above=False)])
    assert alerts.check("AAPL", 199.99, NOW) == []
    assert alerts.check("MSFT", 500.0, NOW) == []
    assert [item["id"] for item in alerts.check("AAPL", 200.0, NOW)] == [1]
    assert alerts.check("AAPL", 201.0, NOW) == []
    assert [item["id"] for item in alerts.check("AAPL", 179.0, NOW)] == [2]
    assert alerts.items[1]["triggered_price"] == 200.0


def test_alert_ignores_trades_from_before_it_was_set():
    alerts = app.Alerts()
    alerts.add(alert(1, 200.0, is_above=True, created_at=NOW))
    assert alerts.check("AAPL", 205.0, NOW - 1) == []
    assert len(alerts.check("AAPL", 205.0, NOW)) == 1


def test_removed_alert_stays_silent():
    alerts = app.Alerts()
    alerts.add(alert(1, 200.0, is_above=True))
    alerts.remove(1)
    assert alerts.check("AAPL", 205.0, NOW) == []


def test_symbols_outside_the_universe_get_a_name_and_sector():
    assert app.describe("^GSPC") == app.Stock("^GSPC", "S&P 500", "Index")
    assert app.describe("^FTSE") == app.Stock("^FTSE", "^FTSE", "Index")
    assert app.describe("BTC-USD") == app.Stock("BTC-USD", "Bitcoin", "Crypto")
    assert app.describe("NEW-USD") == app.Stock("NEW-USD", "NEW-USD", "Crypto")
