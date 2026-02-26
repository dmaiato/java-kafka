package org.example.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Creates all Kafka topics used across the four error-handling patterns.
 *
 * Topics:
 *   source-topic    – where orders are originally published
 *   target-topic    – successfully processed orders land here
 *   dead-letter-topic – invalid / unprocessable messages (Patterns 2, 3, 4)
 *   retry-topic     – orders waiting for missing dependencies (Patterns 3, 4)
 *   redirect-topic  – tracks in-flight retries to preserve order (Pattern 4)
 */
@Configuration
public class KafkaTopicsConfig {

    @Value("${kafka.topics.source}")    private String sourceTopic;
    @Value("${kafka.topics.target}")    private String targetTopic;
    @Value("${kafka.topics.dead-letter}") private String deadLetterTopic;
    @Value("${kafka.topics.retry}")     private String retryTopic;
    @Value("${kafka.topics.redirect}")  private String redirectTopic;

    @Bean public NewTopic sourceTopic()     { return TopicBuilder.name(sourceTopic).partitions(3).replicas(1).build(); }
    @Bean public NewTopic targetTopic()     { return TopicBuilder.name(targetTopic).partitions(3).replicas(1).build(); }
    @Bean public NewTopic deadLetterTopic() { return TopicBuilder.name(deadLetterTopic).partitions(1).replicas(1).build(); }
    @Bean public NewTopic retryTopic()      { return TopicBuilder.name(retryTopic).partitions(1).replicas(1).build(); }
    @Bean public NewTopic redirectTopic()   { return TopicBuilder.name(redirectTopic).partitions(1).replicas(1).build(); }
}