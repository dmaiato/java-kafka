package org.example.pattern1;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.model.Order;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * ============================================================
 * PATTERN 1 – STOP ON ERROR
 * ============================================================
 *
 * WHEN TO USE:
 *   Events MUST be processed in strict order without any gaps.
 *   Example: Change-Data-Capture (CDC) streams from a database.
 *   Skipping or deferring a single event could leave downstream
 *   systems in an inconsistent state.
 *
 * HOW IT WORKS:
 *   If any exception is thrown while processing a message,
 *   the listener throws the exception upward and lets the
 *   consumer stop (or be restarted by the container). The
 *   Kafka offset is NOT committed, so the same message will
 *   be retried on the next startup.
 *
 *   Manual intervention is required to resolve the root cause
 *   before the consumer can proceed.
 *
 * TRADE-OFFS:
 *   ✅ Guarantees strict order
 *   ✅ No message is ever skipped
 *   ❌ A single bad message halts all processing
 *   ❌ Requires human intervention
 * ============================================================
 */
@Profile("pattern1")
@Slf4j
@Component
@RequiredArgsConstructor
public class StopOnErrorConsumer {

    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * The listener has NO error handler — any exception propagates up
     * and causes the consumer to stop committing offsets.
     *
     * Spring's default behavior (ack-mode=BATCH) will NOT advance
     * the offset when an exception escapes the listener.
     */
    @KafkaListener(topics = "${kafka.topics.source}", groupId = "pattern1-group")
    public void consume(String rawMessage) {
        log.info("[PATTERN 1] Received message: {}", rawMessage);

        try {
            Order order = objectMapper.readValue(rawMessage, Order.class);
            processOrder(order);
            log.info("[PATTERN 1] ✅ Successfully processed order: {}", order.getOrderId());

        } catch (Exception e) {
            // We do NOT catch the exception silently.
            // Re-throwing forces the consumer to stop and retry.
            log.error("[PATTERN 1] ❌ FATAL error processing message. STOPPING consumer. Error: {}", e.getMessage());
            throw new RuntimeException("Processing failed — consumer must stop. Message: " + rawMessage, e);
        }
    }

    private void processOrder(Order order) {
        if (order.isValid()) {
            // In Pattern 1, any invalid message is a fatal error
            throw new IllegalArgumentException("Invalid order data: " + order);
        }
        log.info("[PATTERN 1] Processing order {} | item={} qty={} total=${}",
                order.getOrderId(), order.getItemId(), order.getQuantity(), order.totalValue());
        // ... business logic here ...
    }
}