package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

/**
 * Demo producer that publishes test messages to source-topic on startup.
 *
 * This lets you run the application and immediately see each pattern in action
 * without needing to manually publish messages via the CLI.
 *
 * It publishes three kinds of messages:
 *   1. VALID   — complete order with price → should succeed (all patterns)
 *   2. INVALID — missing required fields   → goes to DLQ (Patterns 2, 3, 4)
 *   3. NO PRICE — valid order, price=null  → goes to retry (Patterns 3, 4)
 *                                            stops consumer (Pattern 1)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DemoProducer implements CommandLineRunner {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${kafka.topics.source}") private String sourceTopic;
    @Value("${spring.profiles.active}") private String activePattern;

    @Override
    public void run(String... args) throws Exception {
        log.info("=================================================");
        log.info("  Kafka Error Handling Patterns Demo");
        log.info("  Active Pattern: {}", activePattern);
        log.info("=================================================");

        Thread.sleep(3000); // Wait for Kafka to be ready

        log.info("Publishing demo messages to source-topic...");

        // --- Message 1: VALID order (price provided) ---
        Order validOrder = Order.builder()
                .orderId("ORDER-001")
                .itemId("ITEM-A")
                .quantity(5)
                .price(new BigDecimal("19.99"))
                .build();
        publish("ORDER-001", validOrder, "VALID order with price");

        Thread.sleep(500);

        // --- Message 2: INVALID order (missing orderId) ---
        Order invalidOrder = Order.builder()
                .orderId("")       // intentionally blank — will fail validation
                .itemId("ITEM-B")
                .quantity(3)
                .price(new BigDecimal("9.99"))
                .build();
        publish("ORDER-002", invalidOrder, "INVALID order (empty orderId)");

        Thread.sleep(500);

        // --- Message 3: Order with MISSING PRICE (recoverable) ---
        Order noPriceOrder = Order.builder()
                .orderId("ORDER-003")
                .itemId("ITEM-A")   // Same item as ORDER-001 — tests ordering in Pattern 4
                .quantity(2)
                .price(null)        // price not available yet
                .build();
        publish("ORDER-003", noPriceOrder, "Order with MISSING PRICE (recoverable)");

        Thread.sleep(500);

        // --- Message 4: Another order for ITEM-A (tests Pattern 4 ordering) ---
        Order followupOrder = Order.builder()
                .orderId("ORDER-004")
                .itemId("ITEM-A")   // Same item — Pattern 4 should queue this behind ORDER-003
                .quantity(1)
                .price(new BigDecimal("19.99"))       // price IS available
                .build();
        publish("ORDER-004", followupOrder, "Follow-up order for ITEM-A (tests Pattern 4 ordering)");

        Thread.sleep(500);

        // --- Message 5: Completely unparseable JSON ---
        String malformedJson = "{ this is not valid JSON }";
        log.info("Publishing MALFORMED JSON to source-topic");
        kafkaTemplate.send(sourceTopic, "ORDER-005", malformedJson);

        log.info("=================================================");
        log.info("  All demo messages published. Watch the logs!");
        log.info("=================================================");
    }

    private void publish(String key, Order order, String description) throws Exception {
        String json = objectMapper.writeValueAsString(order);
        log.info("Publishing [{}]: {}", description, json);
        kafkaTemplate.send(sourceTopic, key, json);
    }
}
