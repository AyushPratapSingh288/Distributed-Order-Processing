package com.orderprocessing.order.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderprocessing.common.event.KafkaTopics;
import com.orderprocessing.order.entity.OrderStatus;
import com.orderprocessing.order.service.IdempotencyService;
import com.orderprocessing.order.service.OrderService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class InventoryEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventConsumer.class);
    private static final String CONSUMER_GROUP = "order-service-inventory-group";
    
    private final OrderService orderService;
    private final IdempotencyService idempotencyService;
    private final ObjectMapper objectMapper;

    public InventoryEventConsumer(OrderService orderService, IdempotencyService idempotencyService, ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.idempotencyService = idempotencyService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_EVENTS, groupId = CONSUMER_GROUP)
    public void consume(String payload) {
        log.info("Received inventory event payload: {}", payload);
        try {
            JsonNode node = objectMapper.readTree(payload);
            UUID eventId = UUID.fromString(node.get("eventId").asText());
            Long orderId = node.get("orderId").asLong();

            if (!idempotencyService.isUnique(CONSUMER_GROUP, eventId)) {
                log.info("Event {} has already been processed by consumer group {}. Ignoring.", eventId, CONSUMER_GROUP);
                return;
            }

            if (node.has("reason")) {
                String reason = node.get("reason").asText();
                log.warn("Inventory reservation failed for order {}. Reason: {}. Cancelling order.", orderId, reason);
                orderService.transitionStatus(orderId, OrderStatus.CANCELLED);
            } else {
                log.info("Inventory successfully reserved for order {}. Moving to pending payment.", orderId);
                orderService.transitionStatus(orderId, OrderStatus.PENDING_PAYMENT);
            }
        } catch (Exception e) {
            log.error("Error processing inventory event payload: {}", payload, e);
        }
    }
}
