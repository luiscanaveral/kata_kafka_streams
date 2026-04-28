# Kafka PoC

A proof-of-concept project demonstrating three approaches to Kafka-based stream processing:

| Module | Description |
|---|---|
| `kafka-core-producers-consumers` | Plain Kafka producers and consumers using the Kafka client API |
| `kafka-streams-app` | Stream processing with the Kafka Streams DSL |
| `flink-app` | Stream processing with Apache Flink connected to Kafka |

## Prerequisites

- Docker & Docker Compose
- Java 11+
- Maven 3.8+
- [Task](https://taskfile.dev) (`brew install go-task` on macOS)

## Architecture

```
                        ┌─────────────────────────────────────────────┐
                        │              Docker Compose                  │
                        │                                              │
                        │  Zookeeper ──► Kafka ──► Kafka UI (:8080)   │
                        │                  │                           │
                        │                  └──► Schema Registry (:8081)│
                        │                                              │
                        │  Flink JobManager (:8082)                    │
                        │  Flink TaskManager                           │
                        └─────────────────────────────────────────────┘

Topics:
  test-topic              ← SimpleProducer writes here
  json-topic              ← JsonProducer writes here
  text-input              ← input for WordCount (Streams & Flink)
  word-count-output       ← Kafka Streams WordCountApp output
  category-aggregates     ← Kafka Streams CategoryAggregationApp output
  flink-word-count-output ← Flink WordCountJob output
  flink-json-output       ← Flink PassthroughJob output
```

## Quick Start

```bash
# 1. Start infrastructure, create topics, and build everything
task setup

# 2. Open Kafka UI in your browser
open http://localhost:8080
```

> `task setup` waits 15 seconds for Kafka to be ready before creating topics. If Kafka isn't up yet, re-run `task topics:create`.

---

## All Available Commands

Run `task --list` to see every available command. The sections below group them by area.

### Infrastructure

```bash
task infra:up        # Start all containers (detached)
task infra:down      # Stop containers
task infra:logs      # Tail all container logs
task infra:status    # Show container status
task infra:reset     # Stop containers AND wipe all volumes (destructive)
```

### Topics

```bash
task topics:create   # Create all required topics
task topics:list     # List topics
task topics:describe # Describe topics (partitions, replicas, etc.)
```

### Build

```bash
task build:core      # Build kafka-core-producers-consumers
task build:streams   # Build kafka-streams-app
task build:flink     # Build flink-app (produces shaded fat JAR)
task build:all       # Build all three modules
```

---

## Module 1 — Kafka Core Producers & Consumers

Plain Kafka client API. No stream processing framework.

```bash
# Send 100 string messages to test-topic (one every 100ms)
task core:producer:simple

# Send 50 JSON product messages to json-topic (one every 200ms)
# Products have id, name, category (electronics/clothing/food/books), and price
task core:producer:json

# Consume messages from test-topic (runs until Ctrl+C)
task core:consumer
```

---

## Module 2 — Kafka Streams

Stateful stream processing using the Kafka Streams DSL. Both apps run as long-lived processes (Ctrl+C to stop).

### WordCountApp

Reads text lines from `text-input`, splits into words, and writes running word counts to `word-count-output`.

```bash
# Terminal 1 — start the streams app
task streams:wordcount

# Terminal 2 — send some text to process
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic text-input

# Terminal 3 — watch the output
task consume:word-count
```

### CategoryAggregationApp

Reads JSON product messages from `json-topic` and aggregates total price per category into `category-aggregates`.

```bash
# Terminal 1 — start the aggregation app
task streams:category

# Terminal 2 — produce some JSON products first
task core:producer:json

# Terminal 3 — watch the aggregated totals
task consume:category-aggregates
```

---

## Module 3 — Apache Flink

Flink jobs run on the Flink cluster inside Docker. Build the fat JAR first, then submit.

```bash
task build:flink
```

### WordCountJob

Reads from `text-input`, counts words, writes to `flink-word-count-output`.

```bash
# Submit the job
task flink:submit:wordcount

# Send input
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic text-input

# Watch output
task consume:flink-word-count
```

### PassthroughJob

Reads JSON messages from `json-topic`, prints them to stdout, and forwards to `flink-json-output`.

```bash
# Submit the job
task flink:submit:passthrough

# Produce some JSON products
task core:producer:json

# Watch output
task consume:flink-json
```

### Managing Flink Jobs

```bash
task flink:jobs                    # List running jobs
task flink:cancel JOB_ID=<id>      # Cancel a job by ID
```

Flink Web UI is available at **http://localhost:8082**.

---

## Ports

| Service | Port |
|---|---|
| Kafka (external) | `9092` |
| Kafka (internal) | `29092` |
| Kafka UI | `8080` |
| Schema Registry | `8081` |
| Flink Web UI | `8082` |
| Zookeeper | `2181` |

---

## Typical End-to-End Flow

```bash
# 1. Start everything
task setup

# 2. Run the Kafka Streams word count app in the background
task streams:wordcount &

# 3. Produce some text
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic text-input

# 4. Watch the word counts roll in
task consume:word-count
```
