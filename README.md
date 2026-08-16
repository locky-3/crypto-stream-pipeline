# crypto-stream-pipeline

A real-time data pipeline that streams live trades from Binance and displays
them on a dashboard. Built from scratch as a hands-on data engineering
learning project.

## What it is

```
Binance WebSocket → Producer → Kafka → Consumer → Postgres → Dashboard (Streamlit)
```

- **producer** — connects to the public Binance WebSocket, sends every trade
  to Kafka as a JSON message.
- **kafka** — message queue/buffer between producer and consumer (KRaft
  mode, single broker, no Zookeeper).
- **consumer** — reads from Kafka, writes each trade into Postgres.
- **postgres** — persistent storage (`trades` table).
- **dashboard** — a Streamlit app that polls the database every few seconds
  and plots a live price chart.

The producer and consumer are fully decoupled — they only communicate
through Kafka, so if Postgres goes down for a moment, no data is lost; it
just waits in the queue until the consumer catches up.

## Requirements

- Docker Desktop (with WSL2 enabled on Windows)

## Project structure

```
crypto-stream-pipeline/
├── producer/
│   ├── producer.py
│   ├── Dockerfile
│   └── requirements.txt
├── consumer/
│   ├── consumer.py
│   ├── Dockerfile
│   └── requirements.txt
├── dashboard/
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── db/
│   └── init.sql
├── docker-compose.yml
└── README.md
```

## Running it

```bash
docker compose up --build
```

The first run builds the producer, consumer, and dashboard images, which can
take a minute or two. On later runs, `--build` can be skipped if nothing
changed.

Dashboard: **http://localhost:8501**

## Changing the trading pair

The symbol is controlled by the `TRADE_SYMBOL` environment variable in
`docker-compose.yml`, shared by `producer` and `dashboard`:

```yaml
producer:
  environment:
    TRADE_SYMBOL: btcusdt

dashboard:
  environment:
    TRADE_SYMBOL: btcusdt
```

Change the value and restart just those two services (no rebuild needed —
the variable is read at container start, not at build time):

```bash
docker compose up -d producer dashboard
```

Old data from a previous symbol stays in the database — the `trades` table
holds every symbol at once, and the dashboard simply filters
`WHERE symbol = '...'` to show the currently selected one.

## Useful commands

```bash
# live logs for a specific service
docker compose logs -f producer
docker compose logs -f consumer

# how many trades are stored so far
docker exec -it crypto-stream-pipeline-postgres-1 psql -U postgres -d crypto -c "SELECT count(*) FROM trades;"

# which symbols are in the database
docker exec -it crypto-stream-pipeline-postgres-1 psql -U postgres -d crypto -c "SELECT DISTINCT symbol FROM trades;"

# stop everything (data in volumes is kept)
docker compose down

# stop and wipe all data (Kafka + Postgres start fresh)
docker compose down -v
```

## Ideas for future development

- Aggregate raw trades into 1-minute OHLC candles in a separate table.
- Track several trading pairs at once (e.g. BTC, ETH, SOL in parallel).
- Batch database writes (commit every N messages instead of every single
  one) to improve throughput on a high-volume stream.
- Improve the time-axis formatting on the dashboard chart.
- Add a transformation layer (e.g. dbt or a simple script) turning raw
  trades into analytics-ready tables.