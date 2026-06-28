package com.orderprocessing.notification.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderprocessing.common.event.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TerminalEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(TerminalEventConsumer.class);
    private static final String CONSUMER_GROUP = "notification-service-group";
    private final ObjectMapper objectMapper;

    public TerminalEventConsumer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = {KafkaTopics.INVENTORY_EVENTS, KafkaTopics.PAYMENT_EVENTS}, groupId = CONSUMER_GROUP)
    public void consume(String payload) {
        log.info("Received event payload in notification service: {}", payload);
        try {
            JsonNode node = objectMapper.readTree(payload);
            Long orderId = node.get("orderId").asLong();

            if (node.has("reason")) {
                String reason = node.get("reason").asText();
                if (node.has("customerId")) {
                    log.info(">>>> SIMULATING NOTIFICATION: Dear Customer, your order #{} has failed payment processing. Reason: {}. We apologize for the inconvenience.", orderId, reason);
                } else {
                    log.info(">>>> SIMULATING NOTIFICATION: Dear Customer, your order #{} has been cancelled because items are out of stock. Reason: {}.", orderId, reason);
                }
            } else if (node.has("transactionId")) {
                String customerId = node.get("customerId").asText();
                String txnId = node.get("transactionId").asText();
                log.info(">>>> SIMULATING NOTIFICATION: Dear Customer {}, your order #{} has been successfully confirmed. Payment transaction: {}. Thank you for your purchase!", 
                        customerId, orderId, txnId);
            } else {
                log.debug("Ignored non-terminal event in notification-service: {}", payload);
            }
        } catch (Exception e) {
            log.error("Error parsing event payload in notification-service", e);
        }
    }
}
