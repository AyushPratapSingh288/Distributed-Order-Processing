package com.orderprocessing.inventory.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderprocessing.common.event.KafkaTopics;
import com.orderprocessing.inventory.service.IdempotencyService;
import com.orderprocessing.inventory.service.InventorySagaService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class PaymentFailedConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentFailedConsumer.class);
    private static final String CONSUMER_GROUP = "inventory-service-payment-group";

    private final InventorySagaService sagaService;
    private final IdempotencyService idempotencyService;
    private final ObjectMapper objectMapper;

    public PaymentFailedConsumer(InventorySagaService sagaService, IdempotencyService idempotencyService, ObjectMapper objectMapper) {
        this.sagaService = sagaService;
        this.idempotencyService = idempotencyService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_EVENTS, groupId = CONSUMER_GROUP)
    public void consume(String payload) {
        log.info("Received payment event payload in inventory service: {}", payload);
        try {
            JsonNode node = objectMapper.readTree(payload);
            
            if (!node.has("reason")) {
                log.debug("Payment event does not contain 'reason'. Skipping release stock logic.");
                return;
            }

            UUID eventId = UUID.fromString(node.get("eventId").asText());
            Long orderId = node.get("orderId").asLong();

            if (!idempotencyService.isUnique(CONSUMER_GROUP, eventId)) {
                log.info("Event {} has already been processed by consumer group {}. Ignoring.", eventId, CONSUMER_GROUP);
                return;
            }

            log.info("Executing compensating transaction: releasing stock for order {}", orderId);
            sagaService.executeCompensation(orderId);

        } catch (Exception e) {
            log.error("Error processing payment event in inventory service: {}", payload, e);
        }
    }
}
