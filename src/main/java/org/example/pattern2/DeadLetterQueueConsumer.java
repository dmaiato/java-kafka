package org.example.pattern2;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * ============================================================
 * PATTERN 2 – DEAD LETTER QUEUE (DLQ)
 * ============================================================
 *
 * WHEN TO USE:
 * Some messages will simply never be processable (bad format,
 * missing required fields, corrupt data). Retrying them makes
 * no sense. We want to keep the main stream flowing while
 * quarantining bad messages for investigation.
 *
 * HOW IT WORKS:
 * ┌─────────────┐     ✅ valid     ┌──────────────┐
 * │ source-topic│ ──────────────▶  │ target-topic │
 * └─────────────┘                  └──────────────┘
 * │           ❌ invalid
 * └──────────────────────▶  ┌──────────────────┐
 * │ dead-letter-topic │
 * └───────────────────┘
 *
 * When an unrecoverable error occurs, the message is published
 * to the dead-letter-topic and the main consumer moves on.
 *
 * TRADE-OFFS:
 * ✅ Main stream is never blocked by bad messages
 * ✅ Dead messages are preserved for analysis/replay
 * ❌ No retry — permanently failed messages need manual reprocessing
 * ❌ If order matters, this pattern doesn't help
 *
 * NOTE: To demo this pattern, set kafka.active-pattern=PATTERN2
 * ============================================================
 */
@Profile("pattern2")
@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterQueueConsumer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${kafka.topics.target}")
    private String targetTopic;
    @Value("${kafka.topics.dead-letter}")
    private String deadLetterTopic;

    @KafkaListener(
            topics = "${kafka.topics.source}",
            groupId = "pattern2-group",
            concurrency = "3"
    )
    public void consume(String rawMessage) {
        log.info("[PATTERN 2] Received message: {}", rawMessage);

        try {
            Order order = parseOrder(rawMessage);
            processOrder(order);

            // ✅ SUCCESS — publish result to target topic
            kafkaTemplate.send(targetTopic, order.getOrderId(), rawMessage);
            log.info("[PATTERN 2] ✅ Order {} → target-topic", order.getOrderId());

        } catch (UnrecoverableException e) {
            // ❌ UNRECOVERABLE — send to Dead Letter Queue, keep processing
            sendToDeadLetter(rawMessage, e.getMessage());

        } catch (Exception e) {
            // Unexpected error — also treat as unrecoverable for this pattern
            sendToDeadLetter(rawMessage, "Unexpected error: " + e.getMessage());
        }
    }

    // -------------------------------------------------------
    // Separate consumer to monitor / log DLQ messages
    // In production, a separate team/process would handle these
    // -------------------------------------------------------
    @KafkaListener(
            topics = "${kafka.topics.dead-letter}",
            groupId = "dlq-monitor-group"
    )
    public void monitorDeadLetterQueue(String rawMessage) {
        log.warn("[PATTERN 2] 🚨 Message in Dead Letter Queue: {}", rawMessage);
        // In production: alert ops team, write to database, trigger manual review workflow, etc.
    }

    // -------------------------------------------------------
    // Helpers
    // -------------------------------------------------------
    private Order parseOrder(String rawMessage) {
        try {
            Order order = objectMapper.readValue(rawMessage, Order.class);
            if (order.isValid()) {
                throw new UnrecoverableException("Order failed validation: missing required fields");
            }
            return order;
        } catch (UnrecoverableException e) {
            throw e;
        } catch (Exception e) {
            throw new UnrecoverableException("Cannot parse message as Order JSON: " + e.getMessage());
        }
    }

    private void processOrder(Order order) {
        log.info("[PATTERN 2] Processing order {} | item={} qty={} total=${}",
                order.getOrderId(), order.getItemId(), order.getQuantity(), order.totalValue());
        // ... business logic here ...
    }

    private void sendToDeadLetter(String rawMessage, String reason) {
        log.warn("[PATTERN 2] ❌ Sending to DLQ. Reason: {} | Message: {}", reason, rawMessage);
        // Optionally enrich the DLQ message with error metadata
        String dlqPayload = String.format("{\"error\":\"%s\",\"original\":%s}", reason, rawMessage);
        kafkaTemplate.send(deadLetterTopic, dlqPayload);
    }

    /**
     * Signals that a message can NEVER be processed and must go to the DLQ.
     */
    static class UnrecoverableException extends RuntimeException {
        UnrecoverableException(String message) {
            super(message);
        }
    }
}