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
    PAY -- "up to $100" --> PC[("payments.completed")]
    PAY -- "over $100" --> PF[("payments.failed")]
    INV -- "in stock" --> IR[("inventory.reserved")]
    INV -- "out of stock" --> IX[("inventory.rejected")]
    PC --> N["notification_service.py"]
    PF --> N
    IR --> N
    IX --> N
```

## Key Kafka & Distributed Systems Patterns

- **Keyed Partitioning** — Messages are keyed by `customer_id`, ensuring all events for the same customer preserve ordering on the same partition.
- **Consumer Group Fan-Out** — `payment_service.py` and `inventory_service.py` consume `orders.validated` independently using separate consumer groups, processing payments and stock reservations in parallel.
- **Manual Offset Commits (At-Least-Once Delivery)** — Transform and decision services set `enable_auto_commit=False` and commit offsets only after downstream writes succeed.
- **Consumer-Side Idempotency** — Payment and inventory services track processed `order_id`s so replayed messages do not double-charge or double-decrement stock.
- **Dead-Letter Queue (DLQ) & Poison-Pill Handling** — A safe JSON deserializer captures malformed payloads instead of crashing consumers; invalid events are published to `orders.dlq` with validation errors plus source topic/partition/offset metadata.
- **Decoupled Domain Logic** — All validation, pricing, payment, inventory, and notification logic lives in pure functions inside `schemas.py`, making it fast and deterministic to test without a running broker.

## Project Structure

| File | Description |
| --- | --- |
| `docker-compose.yml` | Single-node Apache Kafka 4.1.1 broker in KRaft mode |
| `config.py` | Topic specs, consumer groups, safe JSON codecs, and Kafka client builders |
| `schemas.py` | Pure validation, enrichment, DLQ, payment, inventory, and notification logic |
| `setup_topics.py` | Idempotently creates all 7 Kafka topics via `KafkaAdminClient` |
| `producer.py` | Publishes a sample batch triggering every branch of the pipeline |
| `validator.py` | Validates and enriches `orders` → `orders.validated` or `orders.dlq` |
| `payment_service.py` | Approves or declines payments against a `$100.00` limit |
| `inventory_service.py` | Reserves or rejects item quantities from an in-memory stock catalog |
| `notification_service.py` | Aggregates all 4 outcome topics into unified status updates |
| `dlq_monitor.py` | Logs dead-lettered events and failure metadata from `orders.dlq` |
| `consumer.py` | Lightweight raw inspector for the `orders` topic |
| `tests/test_pipeline.py` | Unit tests covering validation, codecs, DLQ, payments, inventory, and end-to-end sample outcomes |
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

## Quickstart

### 1. Start Kafka

Requires Docker with the Compose plugin:

```bash
docker compose up -d
```

Kafka listens on `localhost:9092`. Override with the `KAFKA_BOOTSTRAP_SERVERS` environment variable if needed.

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

### 4. Start the pipeline services

Open separate terminals (with `.venv` activated) and run:

```bash
python validator.py
python payment_service.py
python inventory_service.py
python notification_service.py
python dlq_monitor.py
```

### 5. Publish sample orders

In another terminal:

```bash
python producer.py
```

The sample batch exercises **every** pipeline path:
- Normal orders (`coffee`, `croissant`, `tea`) → `payments.completed` and `inventory.reserved`
- High-value order (`12x sandwich`, `$114.00`) → `payments.failed`
- Over-stock order (`15x muffin`, `10` available) → `inventory.rejected`
- Two invalid orders (unknown item / negative quantity, missing `customer_id` / zero price) → `orders.dlq`

Stop services with `Ctrl+C`, and stop Kafka with:

```bash
docker compose down
```

## Running Tests (No Broker Required)

```bash
python -m unittest discover -s tests -v
```

## Roadmap / Future Enhancements

- Persist inventory stock and processed `order_id`s in PostgreSQL or SQLite instead of memory
- Add a retry topic with exponential backoff for transient payment failures
- Enforce Avro/JSON Schema contracts with a Schema Registry
- Add a FastAPI ingestion endpoint and Prometheus metrics

## License

Released under the [MIT License](LICENSE).
