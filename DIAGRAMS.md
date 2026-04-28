# Architecture & Data Flow Diagrams

## 1. Infrastructure Overview

All services are orchestrated via Docker Compose.

```mermaid
graph TD
    ZK[Zookeeper :2181]
    K[Kafka Broker :9092 / :29092]
    UI[Kafka UI :8080]
    SR[Schema Registry :8081]
    FJM[Flink JobManager :8082]
    FTM[Flink TaskManager]

    ZK --> K
    K --> UI
    K --> SR
    K --> FJM
    FJM --> FTM
```

---

## 2. Simple Producer → Consumer (test-topic)

`SimpleProducer` sends 100 plain-string messages. `SimpleConsumer` reads them back.

```mermaid
sequenceDiagram
    participant SP as SimpleProducer
    participant K as Kafka (test-topic)
    participant SC as SimpleConsumer

    loop 100 messages
        SP->>K: send(key-N, "message-N-<timestamp>")
        K-->>SP: ack (partition, offset)
    end

    SC->>K: subscribe(test-topic)
    loop poll loop
        K-->>SC: ConsumerRecords
        SC->>SC: print key / value / partition / offset
    end
```

---

## 3. JSON Producer → json-topic

`JsonProducer` serialises `Product` POJOs to JSON and publishes them.

```mermaid
flowchart LR
    JP[JsonProducer]
    subgraph Product fields
        id
        name
        category
        price
    end
    JP -->|"Jackson → JSON string\nkey = product.id"| JT[(json-topic)]
```

---

## 4. Kafka Streams — Word Count

`WordCountApp` reads free text, tokenises it, and maintains a running count per word backed by a state store.

```mermaid
flowchart LR
    TI[(text-input)]
    FMV["flatMapValues\n(lowercase + split on \\W+)"]
    GB["groupBy word"]
    CNT["count()\n→ KTable word-counts-store"]
    WCO[(word-count-output)]

    TI --> FMV --> GB --> CNT --> WCO
```

---

## 5. Kafka Streams — Category Aggregation

`CategoryAggregationApp` reads JSON products, extracts `category` and `price`, and aggregates total spend per category.

```mermaid
flowchart LR
    JT[(json-topic)]
    MV["mapValues\nparse JSON → 'category|price'"]
    GB["groupBy category"]
    AGG["aggregate()\n+ price per category\n→ KTable category-totals-store"]
    CA[(category-aggregates\nkey=category, value=Double)]

    JT --> MV --> GB --> AGG --> CA
```

---

## 6. Flink — Word Count Job

`WordCountJob` is a stateful streaming job submitted to the Flink cluster. It reads from `text-input`, counts words, and emits `word:count` strings.

```mermaid
flowchart LR
    TI[(text-input)]
    subgraph Flink Cluster
        SRC["KafkaSource\ngroup: flink-wordcount-group\noffset: latest"]
        FM["flatMap\nlowercase + split on \\W+\n→ Tuple2(word, 1)"]
        KB["keyBy word"]
        SUM["sum(1)\nrunning total per key"]
        MAP["map\n→ 'word:count' string"]
        SNK["KafkaSink\nAT_LEAST_ONCE"]
    end
    FWCO[(flink-word-count-output)]

    TI --> SRC --> FM --> KB --> SUM --> MAP --> SNK --> FWCO
```

---

## 7. Flink — Passthrough Job

`PassthroughJob` reads raw JSON from `json-topic`, prints each record to stdout, and forwards it unchanged to `flink-json-output`.

```mermaid
flowchart LR
    JT[(json-topic)]
    subgraph Flink Cluster
        SRC2["KafkaSource\ngroup: flink-passthrough-group\noffset: earliest"]
        PRT["stream.print()\n→ stdout"]
        SNK2["KafkaSink\nAT_LEAST_ONCE"]
    end
    FJO[(flink-json-output)]

    JT --> SRC2 --> PRT
    SRC2 --> SNK2 --> FJO
```

---

## 8. Full System — All Topics & Data Flows

```mermaid
flowchart TD
    SP[SimpleProducer]
    JP[JsonProducer]

    TT[(test-topic)]
    JT[(json-topic)]
    TI[(text-input)]

    SC[SimpleConsumer]
    WCA[Kafka Streams\nWordCountApp]
    CATA[Kafka Streams\nCategoryAggregationApp]
    FWC[Flink\nWordCountJob]
    FPT[Flink\nPassthroughJob]

    WCO[(word-count-output)]
    CA[(category-aggregates)]
    FWCO[(flink-word-count-output)]
    FJO[(flink-json-output)]

    SP -->|"string messages"| TT
    TT --> SC

    JP -->|"JSON products"| JT
    JT --> CATA --> CA
    JT --> FPT --> FJO

    TI --> WCA --> WCO
    TI --> FWC --> FWCO
```

---

## 9. Deployment Sequence (task setup)

```mermaid
sequenceDiagram
    participant Dev as Developer
    participant DC as Docker Compose
    participant K as Kafka
    participant MVN as Maven

    Dev->>DC: task infra:up
    DC-->>Dev: Zookeeper, Kafka, Kafka UI, Schema Registry, Flink started

    Dev->>Dev: sleep 30s (wait for Kafka ready)

    Dev->>K: task topics:create
    K-->>Dev: 7 topics created

    Dev->>MVN: task build:all
    MVN-->>Dev: kafka-core JAR, streams JAR, flink fat-JAR built
```
