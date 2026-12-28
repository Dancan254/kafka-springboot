[← Back to the README](../README.md)

# Reference

## Service topology

| Container | Host port | Role |
|---|---|---|
| `kafka-1` | 9092 | broker + controller, node 1 |
| `kafka-2` | 9093 | broker + controller, node 2 |
| `kafka-3` | 9094 | broker + controller, node 3 |
| `schema-registry` | 8085 | schema store (container listens on 8081) |
| `kafka-ui` | 8080 | management UI |
| `kafka-exporter` | 9308 | consumer lag + topic offsets for Prometheus |
| `otel-collector` | 4317 / 4318 | OTLP receiver (metrics, traces, logs) |
| `prometheus` | 9090 | metrics store |
| `tempo` | 3200 | trace store (query API; OTLP ingest is on 4318) |
| `loki` | 3100 | log store |
| `grafana` | **3001** | dashboards (container listens on 3000) |

All services share the `kafka-network` bridge. Inter-broker traffic uses the internal `PLAINTEXT` listener on 29092; controller Raft consensus uses 29093. Apps on the host connect via `localhost:9092,9093,9094`.

**Running the CLI inside a container?** Use the internal listener — `--bootstrap-server kafka-1:29092`. Using `localhost:9092` there makes the client try to reach nodes 2 and 3 at addresses that don't exist inside the container.

## REST API

The consumer exposes the persisted events on `:8082`:

```bash
GET /api/v1/wikimedia/events          # paginated, newest first
GET /api/v1/wikimedia/events/recent   # 10 most recent
GET /api/v1/wikimedia/events/wiki/enwiki
GET /api/v1/wikimedia/events/type/edit    # edit | new | log | categorize
GET /api/v1/wikimedia/events/stats        # totals, bot vs human, by wiki, by type
```

H2 console at `http://localhost:8082/h2-console` — JDBC URL `jdbc:h2:mem:wikimediadb`, user `sa`, password `password`.

## Observability

All three signals are pushed over OTLP to the collector, which fans them out:

| Signal | To | View in |
|---|---|---|
| Metrics | Prometheus `:9090` | Grafana |
| Traces | Tempo (OTLP ingest `:4318`, queries `:3200`) | Grafana → Explore → Tempo |
| Logs | Loki `:3100` | Grafana → Explore → Loki |

`kafka-exporter` is scraped directly by Prometheus for consumer lag — the metric worth alerting on:

```promql
sum(kafka_consumergroup_lag{consumergroup="wikimedia-consumer-group"})
```

Grafana is at **`http://localhost:3001`** (`admin` / `admin`). Add Prometheus (`http://prometheus:9090`), Tempo (`http://tempo:3200`), and Loki (`http://loki:3100`) as data sources, then import dashboards **7589** (Kafka Exporter) and **12900** (JVM Micrometer).

Apps run on the host by default and export to `http://localhost:4318`. Running them inside the compose network instead? Set `OTEL_COLLECTOR_URL=http://otel-collector:4318`.

Setup, verification, and the four ways this stack can fail silently: [Lesson 26](../lessons/part-5-production/26-observability.md).

## Project structure

```
kafka-springboot/
├── lessons/                      # the 28-lesson course — start here to learn
├── docker-compose.yml            # 3-broker KRaft cluster + observability stack
├── prometheus.yml
├── otel-collector-config.yml
├── tempo-config.yml
│
├── producer/                     # :8081 — reads Wikimedia SSE, publishes to Kafka
│   └── src/main/java/com/javaguy/producer/
│       ├── config/               # WebClientConfig, WikimediaTopicConfig
│       ├── controller/           # WikimediaController — GET /api/v1/wikimedia
│       ├── producer/             # WikimediaProducer — KafkaTemplate + send callback
│       └── stream/               # WikimediaStreamConsumer — SSE → Kafka
│
└── consumer/                     # :8082 — consumes, persists, exposes REST API
    └── src/main/java/com/javaguy/consumer/
        ├── config/               # KafkaConsumerConfig (error handler + DLT), topics
        ├── consumer/             # WikimediaConsumer, WikimediaDltConsumer
        ├── controller/           # WikimediaEventController
        ├── dto/                  # WikimediaEventDto — Jackson record
        ├── entity/               # WikimediaEvent — JPA + Kafka provenance columns
        └── repository/           # Spring Data JPA + aggregation queries
```

## Detailed architecture

```mermaid
flowchart TD
    SSE["Wikimedia SSE Stream\nstream.wikimedia.org/v2/stream/recentchange"]

    subgraph ProducerSvc["Producer Service  :8081"]
        WSC["WikimediaStreamConsumer\nWebClient / Flux"]
        WP["WikimediaProducer\nKafkaTemplate"]
        WSC --> WP
    end

    SSE -->|"Server-Sent Events — one JSON per edit"| WSC

    subgraph KafkaCluster["Kafka Cluster — KRaft, 3 brokers"]
        K1["kafka-1  :9092\nbroker + controller"]
        K2["kafka-2  :9093\nbroker + controller"]
        K3["kafka-3  :9094\nbroker + controller"]
        TP["wikimedia-stream\nPartitions: 3  ·  Replication: 3  ·  Min-ISR: 2"]
        K1 & K2 & K3 --- TP
    end

    WP -->|"acks=all · idempotent · snappy"| KafkaCluster

    subgraph ConsumerSvc["Consumer Service  :8082"]
        WC["WikimediaConsumer\ngroup: wikimedia-consumer-group"]
        T0["Thread-0 → Partition 0"]
        T1["Thread-1 → Partition 1"]
        T2["Thread-2 → Partition 2"]
        EH["DefaultErrorHandler\nretry 1 s → 2 s → 4 s\n→ DeadLetterPublishingRecoverer"]
        WC --> T0 & T1 & T2
        T0 & T1 & T2 --> EH
    end

    KafkaCluster -->|"manual-ack · read_committed · 3 threads"| ConsumerSvc

    subgraph DLTTopic["wikimedia-stream.dlt  ·  3 partitions  ·  30-day retention"]
        DLTC["WikimediaDltConsumer\ngroup: wikimedia-dlt-consumer-group"]
    end

    EH -->|"failed record + diagnostic headers"| DLTTopic
```
