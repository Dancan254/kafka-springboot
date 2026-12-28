[![Kafka with Spring Boot. Stream live Wikipedia edits through a real cluster. 28 lessons and the full code.](docs/images/banner.png)](lessons/README.md)

<div align="center">

**Learn Kafka by streaming live Wikipedia edits.**<br>
28 lessons that build one real project: a 3-broker cluster and two Spring Boot apps.

### [Start the course →](lessons/README.md)

[How it works](#how-it-works) · [Run it](#run-it) · [Find a topic](#where-the-concepts-are-explained) · [Reference](docs/reference.md)

</div>

**New to Kafka?** [Start with the lessons](lessons/README.md). The first seven use only a web page and the command line, and Java arrives in lesson 8. The rest of this page is for the finished code.

## How it works

![Live Wikimedia edits reach the producer app over SSE, then a Kafka cluster with 3 brokers. The consumer app reads them with 3 threads and manual acknowledgement, and saves them to H2 behind a REST API. After 3 retries, failed records go to a dead-letter topic kept for 30 days.](docs/images/architecture.png)

**Built with** Java 25 · Spring Boot 4.1 · Kafka in KRaft mode · OpenTelemetry · Grafana

[Ports, REST API, monitoring and a detailed diagram](docs/reference.md)

## Run it

**Prerequisites:** Docker ≥ 24, Docker Compose v2, Java 25, Maven 3.9+, ~4 GB free RAM.

```bash
# 1. Start the cluster and observability stack (11 containers)
docker compose up -d

# 2. Wait for the brokers to report (healthy) — not just Up
docker compose ps kafka-1 kafka-2 kafka-3

# 3. Verify the KRaft quorum elected a controller
docker exec kafka-1 kafka-metadata-quorum \
  --bootstrap-server kafka-1:29092 describe --status
```

Then, in two terminals:

```bash
cd consumer && ./mvnw spring-boot:run    # :8082
cd producer && ./mvnw spring-boot:run    # :8081
```

Start the stream and watch records flow:

```bash
curl http://localhost:8081/api/v1/wikimedia

docker exec kafka-1 kafka-get-offsets \
  --bootstrap-server kafka-1:29092 --topic wikimedia-stream
```

> Run `docker compose stop` / `start` between sessions. `docker compose down -v` destroys the volumes — every topic, message, and consumer offset.

## Where the concepts are explained

Every design decision in this codebase is justified in a lesson. Rather than duplicate that here:

| Topic | Lesson |
|---|---|
| Topics, partitions, offsets | [01](lessons/part-1-kafka-without-code/01-what-kafka-actually-is.md) · [03](lessons/part-1-kafka-without-code/03-first-topic-by-hand.md) |
| Keys and partition affinity | [04](lessons/part-1-kafka-without-code/04-partitions-and-keys.md) · [11](lessons/part-2-producer/11-keys-and-partition-affinity.md) |
| Consumer groups, lag, replay | [05](lessons/part-1-kafka-without-code/05-offsets-and-consumer-groups.md) |
| Replication, ISR, `min.insync.replicas` | [06](lessons/part-1-kafka-without-code/06-replication-and-isr.md) |
| KRaft and the controller quorum | [07](lessons/part-1-kafka-without-code/07-kraft-no-zookeeper.md) |
| Topic configuration as code | [09](lessons/part-2-producer/09-topics-as-code.md) |
| `acks` and the idempotent producer | [10](lessons/part-2-producer/10-acks-and-idempotence.md) |
| Batching, `linger.ms`, compression | [12](lessons/part-2-producer/12-batching-linger-compression.md) |
| Manual acknowledgment, delivery semantics | [17](lessons/part-3-consumer/17-manual-acknowledgment.md) |
| Concurrency and rebalancing | [19](lessons/part-3-consumer/19-concurrency-and-rebalancing.md) |
| Retries and the error handler | [20](lessons/part-4-resilience/20-error-handler-and-retries.md) |
| Dead-letter topic and its headers | [21](lessons/part-4-resilience/21-dead-letter-topics.md) · [22](lessons/part-4-resilience/22-dlt-headers-and-replay.md) |
| Testing with Testcontainers | [24](lessons/part-5-production/24-testing-with-testcontainers.md) |
| Schema Registry and Avro | [25](lessons/part-5-production/25-schema-registry-and-avro.md) |
| Observability (OTel, Prometheus, Grafana) | [26](lessons/part-5-production/26-observability.md) |
| CLI toolbox, incident recipes, production checklist | [27](lessons/part-5-production/27-ops-and-production-checklist.md) |

## Before you copy this into production

It is a **teaching artifact**, not a deployable system. Specifically:

- **No security at all.** `PLAINTEXT` listeners, no authentication, no ACLs, and a database password committed to git.
- **H2 in memory** with `ddl-auto: create-drop`. Production wants a real database, `validate`, and Flyway migrations.
- **The producer sends records without a key**, so there is no ordering guarantee between two edits to the same page. Deliberate — this pipeline only counts and stores events — but it constrains every future consumer. See [Lesson 11](lessons/part-2-producer/11-keys-and-partition-affinity.md).
- **The consumer stores duplicates on redelivery.** `(kafka_partition, kafka_offset)` is indexed but not unique. See [Lesson 18](lessons/part-3-consumer/18-persisting-with-jpa.md).
- **`WikimediaEventController` returns JPA entities** directly. [Lesson 23](lessons/part-5-production/23-rest-api-over-events.md) builds the version with response DTOs and explains the cost.
- **Tracing samples at 100%.** Fine locally, ruinous at scale.

The full production checklist lives in [Lesson 27](lessons/part-5-production/27-ops-and-production-checklist.md).

## Changelog

See [CHANGELOG.md](CHANGELOG.md).

## Who made this

**Ian Dancan** ([@your_javaguy](https://www.youtube.com/@your_javaguy)), a backend engineer in Nairobi who teaches Java and Spring Boot.
