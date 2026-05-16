package com.xmpp.plate.service;

import com.xmpp.plate.dto.MessageEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Service for producing messages to Kafka
 */
@Service
@Slf4j
public class KafkaProducerService {

    @Autowired
    private KafkaTemplate<String, MessageEvent> kafkaTemplate;

    @Value("${kafka.topic.messages}")
    private String messagesTopic;

    /**
     * Publishes a message event to the default messages topic
     * @param messageEvent The message event to publish
     */
    public void publishMessage(MessageEvent messageEvent) {
        publishToTopic(messagesTopic, messageEvent);
    }

    /**
     * Publishes a message event to a specific Kafka topic
     * @param topic The Kafka topic to publish to
     * @param messageEvent The message event to publish
     */
    public void publishToTopic(String topic, MessageEvent messageEvent) {
        log.info("Publishing message to Kafka topic '{}': from {} to {}",
            topic, messageEvent.getFromPlateNumber(), messageEvent.getToPlateNumber());

        CompletableFuture<SendResult<String, MessageEvent>> future =
            kafkaTemplate.send(topic, messageEvent.getFromPlateNumber(), messageEvent);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Message published successfully to Kafka topic '{}': offset={}, partition={}",
                    topic, result.getRecordMetadata().offset(),
                    result.getRecordMetadata().partition());
            } else {
                log.error("Failed to publish message to Kafka topic '{}'", topic, ex);
            }
        });
    }
}
