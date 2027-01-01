# kafka-orders-pipeline

![Python](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.1.1%20(KRaft)-231F20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green.svg)

An event-driven, multi-stage order processing pipeline built with **Python** (`kafka-python`) and **Apache Kafka 4.1.1** running locally in **KRaft mode** (no ZooKeeper required).

This project demonstrates production-style Kafka patterns in a clean, minimal codebase with zero framework bloat and full unit-test coverage of business logic.

## Architecture

```mermaid
flowchart LR
    P["producer.py (key: customer_id)"] --> O[("orders (3 partitions)")]
    O --> V["validator.py"]
    V -- "invalid / malformed" --> DLQ[("orders.dlq")]
    DLQ --> M["dlq_monitor.py"]
    V -- "valid + enriched" --> OV[("orders.validated (3 partitions)")]
    OV --> PAY["payment_service.py"]
    OV --> INV["inventory_service.py"]
    OV --> RISK["risk_service.py (IsolationForest)"]
    PAY -. "idempotency" .- DB[("SQLite state store\n(data/pipeline_state.db)")]
    INV -. "stock + idempotency" .- DB
    RISK -. "velocity + idempotency" .- DB
    PAY -- "up to $100" --> PC[("payments.completed")]
    PAY -- "over $100" --> PF[("payments.failed")]
    INV -- "in stock" --> IR[("inventory.reserved")]
    INV -- "out of stock" --> IX[("inventory.rejected")]
    RISK -- "risk score" --> RS[("orders.risk_scored")]
    PC --> N["notification_service.py"]
    PF --> N
    IR --> N
    IX --> N
    RS --> N
```

## Key Kafka & Distributed Systems Patterns

- **Keyed Partitioning** — Messages are keyed by `customer_id`, ensuring all events for the same customer preserve ordering on the same partition.
- **Consumer Group Fan-Out** — `payment_service.py`, `inventory_service.py`, and `risk_service.py` consume `orders.validated` independently using separate consumer groups, processing payments, stock reservations, and ML anomaly scoring in parallel.
- **Real-Time ML Anomaly Scoring** — `risk_model.py` + `risk_service.py` run a `scikit-learn` `StandardScaler` + `IsolationForest` pipeline trained via `train_model.py` (or auto-trained on startup if missing), using per-customer order velocity from SQLite and publishing `risk_score` / `risk_level` / `is_anomaly` to `orders.risk_scored`.
- **Manual Offset Commits (At-Least-Once Delivery)** — Transform and decision services set `enable_auto_commit=False` and commit offsets only after downstream writes succeed.
- **Durable Consumer-Side Idempotency & Inventory State** — `payment_service.py` and `inventory_service.py` persist processed `order_id`s, outcome events, and stock levels in SQLite (`state_store.py`) using WAL mode and `BEGIN IMMEDIATE` transactions. Outcomes are written with `published=0` atomically alongside stock updates and marked `published=1` only after Kafka acknowledges the publish, preventing both double-decrements and dropped events across restarts.
- **Dead-Letter Queue (DLQ) & Poison-Pill Handling** — A safe JSON deserializer captures malformed payloads instead of crashing consumers; invalid events (including `NaN`/`Infinity` prices and malformed records on `orders.validated`) are published to `orders.dlq` with validation errors plus source topic/partition/offset metadata.
- **Exact Money Math & Graceful Shutdown** — Order totals use `Decimal` rounding (`ROUND_HALF_UP`), services log in a consistent timestamped format via stdlib `logging`, and all pipeline consumers handle `SIGINT`/`SIGTERM` cleanly between messages.
- **Decoupled Domain Logic** — All validation, pricing, payment, inventory, and notification logic lives in pure functions inside `schemas.py`, making it fast and deterministic to test without a running broker.

## Project Structure

| File | Description |
| --- | --- |
| `docker-compose.yml` | Single-node Apache Kafka 4.1.1 broker in KRaft mode |
| `config.py` | Topic specs, consumer groups, env-based settings, safe JSON codecs, logging, signal handling, and Kafka client builders |
| `schemas.py` | Pure validation (including downstream order checks), `Decimal` pricing, DLQ, payment, inventory, and notification logic |
| `state_store.py` | Zero-dependency SQLite store (WAL mode) for durable inventory stock, customer velocity, and atomic idempotent outcome tracking |
| `risk_model.py` | `scikit-learn` (`StandardScaler` + `IsolationForest`) feature extraction, training, and anomaly scoring |
| `train_model.py` | Offline CLI script to train and save the `IsolationForest` model artifact |
| `setup_topics.py` | Idempotently creates all 8 Kafka topics via `KafkaAdminClient` |
| `producer.py` | Publishes a sample batch triggering every branch of the pipeline |
| `validator.py` | Validates and enriches `orders` → `orders.validated` or `orders.dlq` |
| `payment_service.py` | Persists and approves/declines payments against `MAX_PAYMENT_AMOUNT` (default `$100.00`) |
| `inventory_service.py` | Atomically reserves or rejects stock from the SQLite inventory catalog |
| `risk_service.py` | Scores validated orders in real time with the `IsolationForest` model → `orders.risk_scored` |
| `dashboard_server.py` | Stdlib HTTP server + API for the web test console (`frontend/`) |
| `frontend/` | HTML, CSS, and vanilla JS control console to test orders, inventory, ML risk, and DLQ |
| `notification_service.py` | Aggregates all 5 outcome topics into unified status updates |
| `dlq_monitor.py` | Logs dead-lettered events and failure metadata from `orders.dlq` |
| `consumer.py` | Lightweight raw inspector for the `orders` topic |
| `tests/test_pipeline.py` | Unit tests covering validation, codecs, DLQ, payments, inventory, SQLite persistence/replay safety, and end-to-end sample outcomes |
| `.github/workflows/ci.yml` | GitHub Actions workflow running syntax checks and unit tests on Python 3.12 & 3.13 |

## Topics

| Topic | Partitions | Purpose |
| --- | --- | --- |
| `orders` | 3 | Incoming raw order events |
| `orders.validated` | 3 | Schema-validated and total-enriched orders |
| `orders.dlq` | 1 | Invalid or malformed orders with error metadata |
| `payments.completed` | 3 | Approved payments |
| `payments.failed` | 1 | Declined payments |
| `inventory.reserved` | 3 | Successfully reserved stock |
| `inventory.rejected` | 1 | Out-of-stock rejections |
| `orders.risk_scored` | 3 | Real-time ML anomaly/risk scores |

## Quickstart

### 1. Start Kafka

Requires Docker with the Compose plugin:

```bash
docker compose up -d
```

Kafka listens on `localhost:9092`. Available environment overrides:

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `STATE_DB_PATH` | `data/pipeline_state.db` | SQLite file shared by payment, inventory, and risk services |
| `RISK_MODEL_PATH` | `models/order_risk_model.joblib` | Trained `scikit-learn` anomaly model artifact path |
| `DASHBOARD_HOST` | `127.0.0.1` | Web dashboard bind host |
| `DASHBOARD_PORT` | `8090` | Web dashboard HTTP port |
| `MAX_PAYMENT_AMOUNT` | `100.00` | Payment approval threshold (must be positive and finite) |
| `LOG_LEVEL` | `INFO` | Console log level (`DEBUG`, `INFO`, `WARNING`, etc.) |

### 2. Set up Python environment

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### 3. Create topics

```bash
python setup_topics.py
```

### 4. Train the ML risk model (optional)

`risk_service.py` auto-trains and saves the model on first startup if missing, or you can pre-train it explicitly:

```bash
python train_model.py
```

### 6. Run the Web Dashboard (One Command)

```bash
python run.py
```

Then open **`http://127.0.0.1:8090`** in your browser:
- If Kafka is running (`docker compose up -d`), `run.py` automatically creates topics and starts all pipeline services + the dashboard in one terminal.
- If Kafka is **not** running, `run.py` starts the dashboard in **Local Simulation Mode** so you can still test every order flow, SQLite inventory, ML risk scoring, and DLQ in the UI.

<details>
<summary>Alternative: run services manually in separate terminals</summary>

Open separate terminals (with `.venv` activated) and run:

```bash
python setup_topics.py
python validator.py
python payment_service.py
python inventory_service.py
python risk_service.py
python notification_service.py
python dlq_monitor.py
python dashboard_server.py
```

Then publish sample orders with `python producer.py` or via the dashboard.
</details>

The sample batch exercises **every** pipeline path:
- Normal orders (`coffee`, `croissant`, `tea`) → `payments.completed` and `inventory.reserved`
- High-value order (`12x sandwich`, `$114.00`) → `payments.failed`
- Over-stock order (`15x muffin`, `10` available) → `inventory.rejected`
- Two invalid orders (unknown item / negative quantity, missing `customer_id` / zero price) → `orders.dlq`

Stop services with `Ctrl+C` (or `SIGTERM`), and stop Kafka with:

```bash
docker compose down
```

Inventory levels and processed `order_id`s persist across service restarts in `data/pipeline_state.db`. To reset local state back to the initial catalog stock, stop the payment and inventory services and remove `data/`.

## Running Tests (No Broker Required)

```bash
python -m unittest discover -s tests -v
```

## Roadmap / Future Enhancements

- Add a retry topic with exponential backoff for transient payment failures
- Add an outbox relay / Postgres backend for multi-host deployments
- Enforce Avro/JSON Schema contracts with a Schema Registry
- Add a FastAPI ingestion endpoint and Prometheus metrics

## License

Released under the [MIT License](LICENSE).
