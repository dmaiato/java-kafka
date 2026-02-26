# Kafka Error Handling Patterns — Demo Project

A Spring Boot + Confluent Kafka demo illustrating the four error-handling patterns described in the [Confluent blog post](https://www.confluent.io/blog/error-handling-patterns-in-kafka/).

---

## Patterns Included

| # | Pattern | File | Use When |
|---|---------|------|----------|
| 1 | **Stop on Error** | `pattern1/StopOnErrorConsumer.java` | Events must be processed in strict order, no exceptions (e.g., CDC streams) |
| 2 | **Dead Letter Queue** | `pattern2/DeadLetterQueueConsumer.java` | Some messages are permanently invalid — route them away, keep main stream flowing |
| 3 | **Retry Topic** | `pattern3/RetryTopicConsumer.java` | Errors are transient (dependency not yet available) — retry later. ⚠️ Order not guaranteed |
| 4 | **Ordered Retry + Redirect** | `pattern4/OrderedRetryConsumer.java` | Like Pattern 3, but order per item must be preserved |

---

## Project Structure

```
src/main/java/com/demo/kafka/
├── KafkaErrorHandlingApplication.java   ← Main entry point
├── DemoProducer.java                    ← Publishes test messages on startup
├── model/
│   └── Order.java                       ← Shared event model
├── config/
│   └── KafkaTopicConfig.java            ← Topic definitions
├── pattern1/
│   └── StopOnErrorConsumer.java
├── pattern2/
│   └── DeadLetterQueueConsumer.java
├── pattern3/
│   └── RetryTopicConsumer.java
└── pattern4/
    └── OrderedRetryConsumer.java
```

---

## Topics Used

| Topic | Purpose |
|-------|---------|
| `source-topic` | Where all incoming orders are published |
| `target-topic` | Successfully processed orders |
| `dead-letter-topic` | Permanently unprocessable messages (Patterns 2, 3, 4) |
| `retry-topic` | Orders awaiting missing dependencies (Patterns 3, 4) |
| `redirect-topic` | Tracks in-flight retries to preserve order (Pattern 4 only) |

---

## Quick Start

### Option A: Local Kafka (Docker)

```bash
docker run -d --name kafka \
  -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=1 \
  -e KAFKA_CFG_PROCESS_ROLES=broker,controller \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  bitnami/kafka:latest
```

### Option B: Confluent Cloud

Uncomment and fill in the Confluent Cloud section in `application.properties`:

```properties
spring.kafka.bootstrap-servers=<YOUR-BOOTSTRAP>:9092
spring.kafka.properties.security.protocol=SASL_SSL
spring.kafka.properties.sasl.mechanism=PLAIN
spring.kafka.properties.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="<API-KEY>" \
  password="<API-SECRET>";
```

---

## Running a Pattern

1. Set the active pattern in `application.properties`:

```properties
kafka.active-pattern=PATTERN2
```

2. Run the application:

```bash
mvn spring-boot:run
```

3. `DemoProducer` will automatically publish five test messages:
   - `ORDER-001` — valid order with price ✅
   - `ORDER-002` — invalid order (empty orderId) ❌
   - `ORDER-003` — valid order but price is null ⏳
   - `ORDER-004` — follow-up order for same item (tests Pattern 4 ordering)
   - `ORDER-005` — malformed JSON ❌

4. Watch the logs for each pattern's routing decisions.

---

## Pattern Decision Guide

```
Do events NEED strict order with NO exceptions?
    YES → Pattern 1 (Stop on Error)
    NO  ↓

Can some messages be permanently unprocessable?
    YES → Pattern 2 (Dead Letter Queue) ─ if no retry needed
    NO  ↓

Are errors transient (missing dependency, temporary unavailability)?
    YES ↓

Does ORDER matter within events for the same entity?
    NO  → Pattern 3 (Retry Topic)   ← simpler, events may arrive out of order
    YES → Pattern 4 (Ordered Retry) ← complex, guarantees per-item ordering
```

---

## Key Implementation Notes

### Pattern 1 — Stop on Error
- No try-catch around the exception — it escapes the listener
- Spring Kafka will NOT commit the offset; same message retried on restart
- Manual fix of root cause required before consumer can resume

### Pattern 2 — Dead Letter Queue
- Exception is caught and swallowed; message published to `dead-letter-topic`
- A separate `@KafkaListener` monitors the DLQ for alerting/logging
- Spring Kafka's `DeadLetterPublishingRecoverer` can automate this in production

### Pattern 3 — Retry Topic
- `RETRY_COUNT_HEADER` tracks attempt number via Kafka headers
- Retry consumer runs with `concurrency = "1"` (fewer instances = fewer resources)
- Spring Kafka's `@RetryableTopic` annotation is a cleaner alternative for production

### Pattern 4 — Ordered Retry
- `pendingRetries` (`ConcurrentHashMap`) is the in-memory store
- On restart: rebuild store by replaying `redirect-topic` from offset 0
- Tombstone = message with `null` value published to `redirect-topic`
- The `orderId` is passed as a Kafka header so the original payload is unchanged
