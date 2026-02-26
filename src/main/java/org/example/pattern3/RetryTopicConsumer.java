package org.example.pattern3;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.example.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;

/**
 * ============================================================
 * PATTERN 3 – RETRY TOPIC
 * ============================================================
 *
 * WHEN TO USE:
 *   Some messages can't be processed RIGHT NOW because a dependency
 *   is temporarily unavailable (e.g., an item price that hasn't
 *   been published yet). These are RECOVERABLE errors — we just
 *   need to wait and retry later.
 *
 * HOW IT WORKS:
 *   ┌─────────────┐ ✅ valid+deps   ┌─────────────┐
 *   │ source-topic│ ──────────────▶ │ target-topic│
 *   └─────────────┘                 └─────────────┘
 *          │ ❌ invalid                     ▲
 *          └──────────────────▶ ┌──────────────────┐
 *                               │ dead-letter-topic │
 *          │ ⏳ missing deps    └──────────────────┘
 *          └──────────────────▶ ┌──────────────────┐
 *                               │   retry-topic    │ ──(after delay)──┐
 *                               └──────────────────┘                  │
 *                                       ▲                             │
 *                                       └─────────────────────────────┘
 *                                         (loops until deps are met or max retries exceeded)
 *
 * ⚠️  IMPORTANT CAVEAT:
 *   Events are NOT guaranteed to arrive at the target topic in
 *   the same order they were received! Events going through the
 *   retry path arrive LATER than events going through the fast
 *   path, even if they were originally received first.
 *   → Use Pattern 4 if ordering matters.
 *
 * TRADE-OFFS:
 *   ✅ Handles recoverable/transient errors gracefully
 *   ✅ Main consumer is not blocked waiting for dependencies
 *   ❌ Events may arrive at target out of order
 *   ❌ Retry topic needs its own consumer instances
 *
 * NOTE: To demo this pattern, set kafka.active-pattern=PATTERN3
 * ============================================================
 */
@Profile("pattern3")
@Slf4j
@Component
@RequiredArgsConstructor
public class RetryTopicConsumer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${kafka.topics.target}")       private String targetTopic;
    @Value("${kafka.topics.dead-letter}")  private String deadLetterTopic;
    @Value("${kafka.topics.retry}")        private String retryTopic;
    @Value("${kafka.retry.max-attempts}")  private int maxAttempts;

    // Header key used to track how many times a message has been retried
    private static final String RETRY_COUNT_HEADER = "x-retry-count";

    // -------------------------------------------------------
    // MAIN CONSUMER — fast path, few instances (e.g., 3)
    // -------------------------------------------------------
    @KafkaListener(
            topics      = "${kafka.topics.source}",
            groupId     = "pattern3-main-group",
            concurrency = "3"
    )
    public void consumeFromSource(String rawMessage) {
        log.info("[PATTERN 3] [MAIN] Received: {}", rawMessage);
        route(rawMessage, 0);
    }

    // -------------------------------------------------------
    // RETRY CONSUMER — slow path, fewer instances (e.g., 1-2)
    // In production, add a delay before consuming (e.g., Thread.sleep or scheduled polling)
    // -------------------------------------------------------
    @KafkaListener(
            topics      = "${kafka.topics.retry}",
            groupId     = "pattern3-retry-group",
            concurrency = "1"
    )
    public void consumeFromRetry(
            String rawMessage,
            @Header(name = RETRY_COUNT_HEADER, required = false) byte[] retryCountBytes
    ) {
        int attempt = retryCountBytes != null
                ? java.nio.ByteBuffer.wrap(retryCountBytes).getInt()
                : 1;
        log.info("[PATTERN 3] [RETRY] Attempt #{}: {}", attempt, rawMessage);

        try { Thread.sleep(2000); } catch (InterruptedException ignored) {}

        route(rawMessage, attempt);
    }

    // -------------------------------------------------------
    // Routing logic — shared by both consumers
    // -------------------------------------------------------
    private void route(String rawMessage, int retryCount) {
        try {
            Order order = objectMapper.readValue(rawMessage, Order.class);

            if (order.isValid()) {
                // ❌ UNRECOVERABLE — bad message, send to DLQ
                log.warn("[PATTERN 3] ❌ Invalid order → dead-letter-topic");
                kafkaTemplate.send(deadLetterTopic, rawMessage);
                return;
            }

            if (order.hasDependenciesMet()) {
                // ⏳ RECOVERABLE — price not yet available
                if (retryCount >= maxAttempts) {
                    log.warn("[PATTERN 3] ⛔ Max retries ({}) exceeded → dead-letter-topic", maxAttempts);
                    kafkaTemplate.send(deadLetterTopic, rawMessage);
                } else {
                    log.info("[PATTERN 3] ⏳ Price missing for item {} → retry-topic (attempt {})",
                            order.getItemId(), retryCount + 1);
                    sendToRetry(rawMessage, retryCount + 1);
                }
                return;
            }

            // ✅ SUCCESS
            processOrder(order);
            kafkaTemplate.send(targetTopic, order.getOrderId(), rawMessage);
            log.info("[PATTERN 3] ✅ Order {} → target-topic", order.getOrderId());

        } catch (Exception e) {
            log.error("[PATTERN 3] Unexpected parse error → dead-letter-topic: {}", e.getMessage());
            kafkaTemplate.send(deadLetterTopic, rawMessage);
        }
    }

    private void sendToRetry(String rawMessage, int nextRetryCount) {
        var record = new ProducerRecord<String, String>(retryTopic, rawMessage);
        // Serialize the int as 4 bytes and attach as a Kafka header
        record.headers().add(
                RETRY_COUNT_HEADER,
                ByteBuffer.allocate(4).putInt(nextRetryCount).array()
        );

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex == null) {
                log.debug("[PATTERN 3] Published to retry-topic with attempt={}", nextRetryCount);
            } else {
                log.error("[PATTERN 3] Failed to publish to retry-topic: {}", ex.getMessage());
            }
        });
    }

    private void processOrder(Order order) {
        log.info("[PATTERN 3] Processing order {} | item={} qty={} price=${} total=${}",
                order.getOrderId(), order.getItemId(), order.getQuantity(),
                order.getPrice(), order.totalValue());
        // ... business logic here ...
    }
}