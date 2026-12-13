"""Checks the whole path from Kafka to the browser, without calling Yahoo Finance.

Starts everything except the producer and Kestra in a separate Compose project with
its own empty volumes, publishes made-up events, builds and tests the dbt models, then
reads the results from the dashboard. Container names are fixed, so stop a running
stack first (docker compose down) and run from the repository root:

    python tests/smoke/smoke.py
"""

import asyncio
import json
import subprocess
import time
import urllib.request
from pathlib import Path

from websockets.asyncio.client import connect

COMPOSE = ["docker", "compose", "--project-name", "stock-pipeline-smoke"]
PUBLISH = (Path(__file__).parent / "publish.py").read_bytes()
URL = "http://localhost:8000"


def compose(*arguments: str, stdin: bytes | None = None) -> None:
    print("+ docker compose", *arguments, flush=True)
    subprocess.run([*COMPOSE, *arguments], input=stdin, check=True)


def publish(what: str) -> None:
    compose("run", "--rm", "--no-TTY", "producer", "python", "-", what, stdin=PUBLISH)


def request(path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body else None
    headers = {"Content-Type": "application/json", "X-Requested-With": "dashboard"}
    with urllib.request.urlopen(urllib.request.Request(URL + path, data, headers), timeout=10) as response:
        return json.load(response)


def wait_for_rows(path: str, minimum: int) -> None:
    for _ in range(30):
        rows = len(request(path)["bars"])
        if rows >= minimum:
            print(f"{path}: {rows} rows", flush=True)
            return
        time.sleep(1)
    raise AssertionError(f"{path}: {rows} rows, expected at least {minimum}")


async def check_live_trade() -> None:
    """A trade reaches the browser and sets off a price alert."""
    async with connect(URL.replace("http", "ws") + "/ws") as socket:
        snapshot = json.loads(await socket.recv())
        assert snapshot["statistics"]["AAPL"]["year_low"] == 79, snapshot["statistics"]
        await socket.send(json.dumps({"watch": ["AAPL"]}))
        request("/api/alerts", {"symbol": "AAPL", "price": 120})
        await asyncio.to_thread(publish, "121.5")

        missing = {"tick", "alert"}
        async with asyncio.timeout(20):
            while missing:
                message = json.loads(await socket.recv())
                if message["type"] == "tick":
                    assert message["price"] == 121.5, message
                    print("Live trade received.", flush=True)
                missing.discard(message["type"])
        print("Price alert received.", flush=True)


def main() -> None:
    try:
        compose("up", "--detach", "--wait", "kafka", "postgres")
        publish("history")
        compose("up", "--detach", "--wait", "consumer", "dbt", "dashboard")
        compose("exec", "--no-TTY", "dbt", "sh", "-c", "dbt seed --quiet && dbt run && dbt test")
        wait_for_rows("/api/bars/AAPL", 80)
        wait_for_rows("/api/daily/AAPL", 390)
        compose("restart", "dashboard")
        compose("up", "--detach", "--wait", "dashboard")
        asyncio.run(check_live_trade())
    except BaseException:
        compose("logs", "--tail", "60", "consumer", "dbt", "dashboard")
        raise
    finally:
        compose("down", "--volumes")
    print("Smoke test passed.")


if __name__ == "__main__":
    main()
