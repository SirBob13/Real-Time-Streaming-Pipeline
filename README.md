# Real-Time E-Commerce Streaming Pipeline

A real-time data engineering pipeline that ingests simulated e-commerce
traffic (clicks + orders), processes it with **Spark Structured
Streaming**, and serves live aggregated metrics through a **Streamlit**
dashboard — all orchestrated with **Docker Compose**.

This project complements [`Retail-Data-Pipeline`](../Retail-Data-Pipeline)
and [`data-lake-project`](../data-lake-project), which cover **batch**
ELT and medallion-architecture analytics. This one focuses on the
**streaming** side of data engineering: continuous ingestion, windowed
aggregation, and low-latency serving.

## Architecture

```mermaid
flowchart LR
    P[Event Producer<br/>Python + Faker] -->|JSON events| K[(Kafka<br/>topic: ecommerce_events)]
    K --> S[Spark Structured Streaming]
    S -->|raw events| PG[(Postgres)]
    S -->|1-min windowed<br/>revenue & activity| PG
    PG --> D[Streamlit Dashboard]
```

**Flow:**
1. **Producer** simulates live storefront traffic — `product_clicked` and
   `order_placed` events with realistic user/product/category
   distributions — and publishes them as JSON to a Kafka topic.
2. **Kafka** (running in KRaft mode, no Zookeeper) buffers the event
   stream across 3 partitions.
3. **Spark Structured Streaming** consumes the topic and runs three
   concurrent queries:
   - Append every raw event to Postgres (audit trail / replay source)
   - Tumbling 1-minute window: total orders + revenue
   - Tumbling 1-minute window: click/order counts per product category
4. **Postgres** stores both the raw stream and the aggregated tables,
   using upserts (`ON CONFLICT`) so late-arriving data within the
   watermark corrects earlier window results.
5. **Streamlit dashboard** polls Postgres every 10 seconds and renders
   live KPIs and charts.

## Tech stack

| Layer          | Technology                                  |
|----------------|----------------------------------------------|
| Ingestion      | Apache Kafka (Bitnami, KRaft mode)           |
| Stream processing | Apache Spark Structured Streaming (PySpark) |
| Storage        | PostgreSQL                                   |
| Serving        | Streamlit + Plotly                           |
| Orchestration  | Docker Compose                               |

## Project structure

```
Real-Time-Streaming-Pipeline/
├── docker-compose.yml
├── producer/            # simulates live e-commerce events -> Kafka
│   ├── producer.py
│   ├── Dockerfile
│   └── requirements.txt
├── spark/               # Structured Streaming job -> Postgres
│   ├── streaming_job.py
│   ├── Dockerfile
│   └── requirements.txt
├── postgres/
│   └── init.sql         # schema: raw_events, revenue_by_minute, activity_by_category
└── dashboard/            # live Streamlit UI
    ├── dashboard.py
    ├── Dockerfile
    └── requirements.txt
```

## Getting started

**Prerequisites:** Docker + Docker Compose.

```bash
git clone https://github.com/SirBob13/Real-Time-Streaming-Pipeline.git
cd Real-Time-Streaming-Pipeline
docker compose up --build
```

This starts, in order: Kafka → topic creation → Postgres → the event
producer → the Spark streaming job → the dashboard.

Once everything is healthy (roughly 1–2 minutes on first run, since
Spark downloads the Kafka/Postgres connector jars the first time it
starts), open:

```
http://localhost:8501
```

You should see order counts and revenue climbing every ~10 seconds as
new windows are aggregated.

To stop everything:

```bash
docker compose down -v
```

## Inspecting the data directly

```bash
docker exec -it postgres psql -U analytics -d ecommerce

-- most recent revenue windows
SELECT * FROM revenue_by_minute ORDER BY window_start DESC LIMIT 10;

-- category activity
SELECT category, event_type, SUM(event_count)
FROM activity_by_category
GROUP BY category, event_type
ORDER BY 3 DESC;
```

## Design notes

- **Kafka in KRaft mode** removes the Zookeeper dependency, keeping the
  Compose stack lighter — a reasonable default for a portfolio-scale
  project.
- **`foreachBatch` + upsert** is used instead of a native streaming JDBC
  sink (Spark doesn't ship one) — this also makes the aggregation
  windows idempotent under Spark's `update` output mode, so re-running
  or late data doesn't create duplicate rows.
- **Watermarking** (`1 minute`) bounds how long Spark keeps state for
  late-arriving events before finalizing a window, keeping memory usage
  predictable for a long-running stream.
- **Configurable throughput**: `EVENTS_PER_SECOND` in
  `docker-compose.yml` controls how fast the producer publishes events,
  useful for demoing load behavior.

## Possible extensions

- Swap the producer for real historical e-commerce data replayed at
  variable speed.
- Add anomaly detection (e.g., sudden revenue drop/spike alerts).
- Replace Postgres with a columnar store (ClickHouse/DuckDB) for
  higher-throughput analytical queries.
- Deploy Kafka + Spark on a managed cloud service (Confluent Cloud /
  Databricks) to demonstrate cloud-native operation.
