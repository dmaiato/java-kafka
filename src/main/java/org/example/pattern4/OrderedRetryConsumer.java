package org.example.pattern4;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.example.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ============================================================
 * PATTERN 4 – ORDERED RETRY WITH REDIRECT TOPIC
 * ============================================================
 *
 * WHEN TO USE:
 *   Like Pattern 3, but you CANNOT allow events for the SAME item
 *   to arrive at the target out of order. Example: inventory updates
 *   where a decrement MUST follow the correct increment.
 *
 * HOW IT WORKS:
 *
 *   The main consumer maintains an IN-MEMORY STORE keyed by itemId.
 *   The store tracks which orders for each item are currently being retried.
 *
 *   ┌──────────────────────────────────────────────────────────┐
 *   │                     MAIN CONSUMER                        │
 *   │                                                          │
 *   │  Receive order                                           │
 *   │      │                                                   │
 *   │      ├─ isValid? No ──▶ dead-letter-topic               │
 *   │      │                                                   │
 *   │      ├─ itemId in in-memory store? Yes ──▶ retry flow   │
 *   │      │   (preserve order — don't leapfrog earlier orders)│
 *   │      │                                                   │
 *   │      ├─ hasDependencies? No ──▶ retry flow              │
 *   │      │   + add orderId to in-memory store               │
 *   │      │                                                   │
 *   │      └─ everything OK ──▶ process & target-topic        │
 *   └──────────────────────────────────────────────────────────┘
 *
 *   Retry flow:
 *     1. Main consumer adds orderId → in-memory store (grouped by itemId)
 *     2. Sends event to retry-topic (with orderId header)
 *     3. Sends orderId to redirect-topic (so it can be tracked / recovered)
 *
 *   Retry consumer:
 *     1. Waits for dependencies (e.g., price)
 *     2. Processes and sends result to target-topic
 *     3. Sends a TOMBSTONE (null value) to redirect-topic to signal completion
 *
 *   Main consumer listens to redirect-topic:
 *     1. On tombstone → removes orderId from in-memory store
 *     2. Subsequent events for that itemId can now go through the fast path
 *
 * RECOVERY:
 *   On crash, the in-memory store is lost. It can be rebuilt by replaying
 *   the redirect-topic from the beginning.
 *
 * TRADE-OFFS:
 *   ✅ Preserves event order per item
 *   ✅ Handles missing dependencies gracefully
 *   ✅ Recoverable after crash via redirect-topic replay
 *   ❌ More complex — three topics, two consumers, in-memory store
 *   ❌ In-memory store must be rebuilt after restart
 *
 * NOTE: To demo this pattern, set kafka.active-pattern=PATTERN4
 * ============================================================
 */
@Profile("pattern4")
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderedRetryConsumer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${kafka.topics.target}")      private String targetTopic;
    @Value("${kafka.topics.dead-letter}") private String deadLetterTopic;
    @Value("${kafka.topics.retry}")       private String retryTopic;
    @Value("${kafka.topics.redirect}")    private String redirectTopic;

    private static final String ORDER_ID_HEADER = "x-order-id";

    /**
     * IN-MEMORY STORE: itemId → set of orderIds currently being retried.
     *
     * If an itemId has entries here, ALL subsequent events for that item
     * must be routed to the retry path to preserve order.
     *
     * On restart, rebuild this store by replaying the redirect-topic.
     */
    private final Map<String, Set<String>> pendingRetries = new ConcurrentHashMap<>();

    // ============================================================
    // MAIN CONSUMER
    // ============================================================
    @KafkaListener(
            topics      = "${kafka.topics.source}",
            groupId     = "pattern4-main-group",
            concurrency = "3"
    )
    public void consumeFromSource(ConsumerRecord<String, String> record) {
        String rawMessage = record.value();
        log.info("[PATTERN 4] [MAIN] Received: {}", rawMessage);

        try {
            Order order = objectMapper.readValue(rawMessage, Order.class);

            // ❌ UNRECOVERABLE — invalid message
            if (order.isValid()) {
                log.warn("[PATTERN 4] ❌ Invalid order {} → dead-letter-topic", order.getOrderId());
                kafkaTemplate.send(deadLetterTopic, rawMessage);
                return;
            }

            // ⏳ CHECK IN-MEMORY STORE:
            // If this item already has orders in the retry path, we MUST
            // route this new order to retry as well — even if it could be
            // processed now — to avoid it overtaking earlier, still-pending orders.
            if (hasItemInRetryPath(order.getItemId())) {
                log.info("[PATTERN 4] ⏳ Item {} has pending retries → routing to retry to preserve order",
                        order.getItemId());
                routeToRetry(order, rawMessage);
                return;
            }

            // ⏳ MISSING DEPENDENCIES — route to retry
            if (order.hasDependenciesMet()) {
                log.info("[PATTERN 4] ⏳ Price missing for item {} → retry-topic", order.getItemId());
                routeToRetry(order, rawMessage);
                return;
            }

            // ✅ ALL GOOD — process normally
            processOrder(order);
            kafkaTemplate.send(targetTopic, order.getOrderId(), rawMessage);
            log.info("[PATTERN 4] ✅ Order {} → target-topic", order.getOrderId());

        } catch (Exception e) {
            log.error("[PATTERN 4] Parse error → dead-letter-topic: {}", e.getMessage());
            kafkaTemplate.send(deadLetterTopic, rawMessage);
        }
    }

    // ============================================================
    // REDIRECT TOPIC CONSUMER — listens for tombstone signals
    // ============================================================
    @KafkaListener(
            topics  = "${kafka.topics.redirect}",
            groupId = "pattern4-redirect-group"
    )
    public void consumeFromRedirect(ConsumerRecord<String, String> record) {
        String itemId  = record.key();
        String orderId = record.value();

        if (orderId == null) {
            // TOMBSTONE — retry completed successfully
            log.info("[PATTERN 4] ✅ Tombstone received for item {} → removing from in-memory store", itemId);
            // In a real implementation, remove the specific orderId tracked via headers
            if (pendingRetries.containsKey(itemId)) {
                // Remove the oldest pending entry for this item
                pendingRetries.get(itemId).stream().findFirst().ifPresent(id -> {
                    pendingRetries.get(itemId).remove(id);
                    if (pendingRetries.get(itemId).isEmpty()) {
                        pendingRetries.remove(itemId);
                    }
                    log.info("[PATTERN 4] Removed orderId {} for item {} from store. Remaining: {}",
                            id, itemId, pendingRetries);
                });
            }
        } else {
            // Track new order in retry path
            pendingRetries.computeIfAbsent(itemId, k -> new LinkedHashSet<>()).add(orderId);
            log.info("[PATTERN 4] Added orderId {} for item {} to in-memory store: {}",
                    orderId, itemId, pendingRetries);
        }
    }

    // ============================================================
    // RETRY CONSUMER (typically 1–2 instances, fewer than main)
    // ============================================================
    @KafkaListener(
            topics      = "${kafka.topics.retry}",
            groupId     = "pattern4-retry-group",
            concurrency = "1"
    )
    public void consumeFromRetry(ConsumerRecord<String, String> record) {
        String rawMessage = record.value();
        log.info("[PATTERN 4] [RETRY] Processing: {}", rawMessage);

        // Simulate a delay before retrying
        try { Thread.sleep(3000); } catch (InterruptedException ignored) {}

        try {
            Order order = objectMapper.readValue(rawMessage, Order.class);

            if (order.hasDependenciesMet()) {
                // Still not ready — re-queue to retry (or give up after max attempts)
                log.info("[PATTERN 4] [RETRY] Still missing price for item {} → re-queuing", order.getItemId());
                routeToRetry(order, rawMessage);
                return;
            }

            // ✅ Dependencies now met — process and publish
            processOrder(order);
            kafkaTemplate.send(targetTopic, order.getOrderId(), rawMessage);
            log.info("[PATTERN 4] [RETRY] ✅ Order {} → target-topic", order.getOrderId());

            // Send TOMBSTONE to redirect-topic to signal this retry is complete
            // Tombstone = null value, key = itemId
            ProducerRecord<String, String> tombstone =
                    new ProducerRecord<>(redirectTopic, order.getItemId(), null);
            kafkaTemplate.send(tombstone);
            log.info("[PATTERN 4] [RETRY] Tombstone sent for item {} to redirect-topic", order.getItemId());

        } catch (Exception e) {
            log.error("[PATTERN 4] [RETRY] Error: {} → dead-letter-topic", e.getMessage());
            kafkaTemplate.send(deadLetterTopic, rawMessage);
        }
    }

    // ============================================================
    // Helpers
    // ============================================================

    private boolean hasItemInRetryPath(String itemId) {
        return pendingRetries.containsKey(itemId) && !pendingRetries.get(itemId).isEmpty();
    }

    private void routeToRetry(Order order, String rawMessage) {
        // 1. Add to in-memory store
        pendingRetries.computeIfAbsent(order.getItemId(), k -> new LinkedHashSet<>())
                .add(order.getOrderId());

        // 2. Send to retry-topic with orderId in header (preserves original payload)
        ProducerRecord<String, String> retryRecord =
                new ProducerRecord<>(retryTopic, order.getOrderId(), rawMessage);
        retryRecord.headers().add(
                new RecordHeader(ORDER_ID_HEADER, order.getOrderId().getBytes(StandardCharsets.UTF_8))
        );
        kafkaTemplate.send(retryRecord);

        // 3. Publish orderId to redirect-topic so it can be tracked (and recovered on restart)
        kafkaTemplate.send(redirectTopic, order.getItemId(), order.getOrderId());

        log.info("[PATTERN 4] Routed order {} (item={}) to retry + redirect topics. In-memory store: {}",
                order.getOrderId(), order.getItemId(), pendingRetries);
    }

    private void processOrder(Order order) {
        log.info("[PATTERN 4] Processing order {} | item={} qty={} price=${} total=${}",
                order.getOrderId(), order.getItemId(), order.getQuantity(),
                order.getPrice(), order.totalValue());
        // ... business logic here ...
    }
}