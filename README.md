# Real-Time Stock Market Data Engineering Pipeline

Streams live prices for the whole S&P 500 from Yahoo Finance through Kafka into PostgreSQL, models them with dbt, orchestrates the work with Kestra, and shows everything in a live web dashboard. It runs locally with Docker Compose and needs no cloud account or API key.

## Architecture

```text
Yahoo Finance
  |  live trades (WebSocket)  +  one-minute and daily bars (history and corrections)
  v
Producer (Python)
  |
  v
Kafka: stock_prices, stock_bars, stock_daily
  |                              \
  v                               \  live trades, pushed straight to the browser
Consumer (Python)                  \
  |                                 v
  v                              Dashboard (FastAPI, WebSocket) --> http://localhost:8000
PostgreSQL raw tables               ^
  |                                 |
  v                                 |
dbt live views ---------------------+
  ^
  |
Kestra (health checks, dbt run, dbt test)
```

The dashboard reads live trades from Kafka directly, so a price is on screen before it is in the database. The dbt models are views, so they are current at every query and not only after the next dbt run.

| Tool | What it does here |
| --- | --- |
| Python | Producer, consumer and dashboard server |
| Kafka and ZooKeeper | Decouple collecting prices from storing and showing them |
| PostgreSQL | Warehouse for raw events, dbt models and Kestra metadata |
| dbt | Staging and mart models, the S&P 500 list, and data tests |
| Kestra | Runs ingestion checks, dbt builds and dbt tests on a schedule |
| pgAdmin | Browser access to the database |

## Quick start

You need Docker with Compose, about 4 GB of memory for Docker, and free local ports `5050`, `5432`, `8000` and `8080`.

```bash
cp .env.example .env
docker compose up -d --build
```

In PowerShell, use `Copy-Item .env.example .env` for the first command.

Open http://localhost:8000. Prices appear within a minute of the containers starting. History for all 503 stocks and the market indexes then loads in the background: first five trading days of one-minute bars, then five years of daily bars, about six minutes in total. A banner shows the progress, and the stock you open is loaded first.

| Service | Address | Default sign-in |
| --- | --- | --- |
| Dashboard | http://localhost:8000 | none |
| Kestra | http://localhost:8080 | `admin@kestra.io` / `Admin1234` |
| pgAdmin | http://localhost:5050 | `admin@stockpipeline.com` / `admin` |
| PostgreSQL | `localhost:5432`, database `stocks` | `admin` / `admin` |

pgAdmin already has the database registered and asks only for the PostgreSQL password.

All ports listen on this computer only. Before setting `BIND_ADDRESS=0.0.0.0` to open them to your network, change every password in `.env`, and note that the dashboard itself has no sign-in.

## Dashboard

- **Markets**: the main indexes, a map of every stock colored by its change today, sector averages, top gainers and losers for the day or the last hour, and volume spikes. Point at a tile for a summary. Select a sector to focus the map, a tile to open the stock, or a spike to jump to that exact minute on the chart.
- **Stock**: candle, line, comparison and table views from one hour to five years, with moving averages, extended hours, the 52-week range, the most traded stocks of the same sector, live trades, a watchlist and CSV export.
- **Price alerts**: on the Stock page, enter a price to be told when the stock reaches it. Each alert goes off once. The server checks every trade, so alerts also work with the page closed, as long as the stack is running. If you allow browser notifications, an open tab in the background can notify you too.
- **Screener**: every stock in one live table. Sort by any column, filter by sector, change, or closeness to the day's or the 52-week high and low, and export the result.
- **Pipeline**: the health of every stage, throughput, delays, recent Kestra runs, and a button that runs the full dbt pipeline.

Press `/` anywhere to search. The theme, watchlist and chart settings are remembered in your browser.

The US market trades from 9:30 AM to 4:00 PM Eastern, with extended hours from 4:00 AM to 8:00 PM. Outside those hours stock prices do not move, and the dashboard shows the last session. To see live trades at any time, add a crypto pair such as `BTC-USD` to `STOCKS`.

## Configuration

Settings live in `.env`. Run `docker compose up -d` after changing them.

| Variable | Meaning | Default |
| --- | --- | --- |
| `STOCKS` | Yahoo Finance symbols, separated by commas. `SP500` adds every S&P 500 company. Symbols listed first load first. | `AAPL,GOOGL,MSFT,AMZN,TSLA,SP500` |
| `INDEXES` | Market indexes shown above the map | `^GSPC,^IXIC,^DJI,^RUT,^VIX` |
| `BACKFILL_DAYS` | Trading days of one-minute history loaded at startup, 1 to 7 | `5` |
| `TRADE_RETENTION_DAYS` | Days to keep individual trades | `3` |
| `BAR_RETENTION_DAYS` | Days to keep one-minute bars | `30` |
| `KAFKA_TOPIC`, `KAFKA_BARS_TOPIC`, `KAFKA_DAILY_TOPIC` | Topics for trades, one-minute bars and daily bars | `stock_prices`, `stock_bars`, `stock_daily` |
| `BIND_ADDRESS` | Address the ports are published on | `127.0.0.1` |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Database sign-in used by every service | `admin`, `admin`, `stocks` |
| `KESTRA_ADMIN_USERNAME`, `KESTRA_ADMIN_PASSWORD` | Kestra sign-in | see above |
| `KESTRA_POSTGRES_SCHEMA` | Schema for Kestra's own tables | `kestra` |
| `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD` | pgAdmin sign-in | see above |

PostgreSQL and pgAdmin read their sign-in only when their volumes are first created. If you change `POSTGRES_USER`, also change `Username` in `pgadmin/servers.json`.

The S&P 500 list, with names and sectors, is the dbt seed `dbt_project/seeds/stock_universe.csv`. Edit it when the index changes.

## Data model

Raw tables, written by the consumer:

- `raw_stock_prices`: individual trades, one partition per day.
- `raw_minute_bars`: one row per stock and minute. Live trades build the current bar, and Yahoo's official bar replaces it about a minute later.
- `raw_daily_bars`: one row per stock and finished trading day, for five years. Reloaded once a day, which also picks up stock splits.
- `pipeline_metrics`: throughput and delays per minute.

The dashboard keeps its price alerts in `price_alerts`.

dbt models in the `mart` schema, all views:

| Model | Contents |
| --- | --- |
| `minute_bars` | Cleaned one-minute bars |
| `daily_bars` | Daily bars, with the day in progress added from the one-minute bars |
| `stock_statistics` | 52-week high and low, average volume, and the closes that yearly and monthly changes are measured from |
| `latest_quotes` | Latest price, previous close and day figures per stock |
| `top_gainers_losers` | The ten largest rises and falls of the day |
| `sector_performance` | Average change and number of rising and falling stocks per sector |
| `moving_average` | 5-minute and 15-minute moving averages |
| `volume_spikes` | Each minute's volume against the hour before it |

For example:

```bash
docker compose exec postgres psql -U admin -d stocks -c "select * from mart.top_gainers_losers"
```

## Kestra flows

All flows are in the `stock_pipeline` namespace and load from `kestra/flows` when Kestra starts. After editing one, run `docker compose restart kestra`.

| Flow | Schedule |
| --- | --- |
| `01_ingest_check` | Every 2 minutes; checks the consumer's health |
| `02_dbt_run` | Every 5 minutes, except when `04_full_pipeline` runs |
| `03_dbt_test` | After each successful `02_dbt_run` |
| `04_full_pipeline` | Every 15 minutes; check, build and test in order |

Run `04_full_pipeline` at any time from the dashboard's Pipeline page or from Kestra.

The flows use the `stock_pipeline-dbt` image, so after changing a dbt model, rebuild it:

```bash
docker compose up -d --build dbt
```

## Reliability

- Trades carry the time they happened, and nothing is invented while the market is closed.
- The consumer moves its Kafka position only after rows are stored, and storing the same event twice has no effect. Restarting Kafka, PostgreSQL or the consumer loses no trades that reached Kafka.
- Malformed events are counted, logged and skipped, so one bad message cannot block the rest.
- Every live connection reconnects by itself. Gaps are filled from Yahoo's official bars.

## Development

```bash
pip install -r requirements-dev.txt
ruff check
pytest

docker compose exec dbt dbt test --project-dir /app/dbt_project --profiles-dir /app/dbt_project
docker compose logs -f producer consumer dashboard
```

`tests/smoke/smoke.py` checks the whole path from Kafka to the browser with made-up events, in a separate Compose project with its own empty volumes. It uses the same container names, so run `docker compose down` first. Your stored data is not touched.

```bash
docker compose build
python tests/smoke/smoke.py
```

GitHub Actions runs the linter, the unit tests and this check on every push (`.github/workflows/ci.yml`).

The dashboard is plain HTML, CSS and JavaScript modules in `dashboard/static`, with no build step. Rebuild with `docker compose up -d --build dashboard`.

Stop the stack with `docker compose down`. Adding `-v` also deletes all stored data.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| No live trades | The market is probably closed; the header shows when it opens. `docker compose logs producer` shows feed problems. |
| Header says "Price feed is delayed" | Yahoo's stream dropped. One-minute bars continue while it reconnects. |
| History loads slowly | Yahoo limits requests. The producer pauses and continues by itself when told to slow down. |
| "port is already allocated" | Another program uses `5050`, `5432`, `8000` or `8080`. Stop it or change the left-hand port in `docker-compose.yml`. |
| dbt fails with "cannot change data type of view column" | The database was created by an older version. Run `docker compose exec dbt dbt run --full-refresh --project-dir /app/dbt_project --profiles-dir /app/dbt_project`. |
| Image downloads time out | Run the same command again; finished layers are kept. |

## Limits

- Yahoo Finance is a free, unofficial feed for personal use. It usually delivers a trade within a few seconds and gives no guarantees.
- Yahoo streams price updates, not every single trade on the exchange.
- Daily volume adds up one-minute bars, so it can be below the official total.

Charts use [TradingView Lightweight Charts](https://github.com/tradingview/lightweight-charts) under the Apache 2.0 license, included in `dashboard/static/vendor`.
