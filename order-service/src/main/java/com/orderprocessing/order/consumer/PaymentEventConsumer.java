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
public class PaymentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);
    private static final String CONSUMER_GROUP = "order-service-payment-group";

    private final OrderService orderService;
    private final IdempotencyService idempotencyService;
    private final ObjectMapper objectMapper;

    public PaymentEventConsumer(OrderService orderService, IdempotencyService idempotencyService, ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.idempotencyService = idempotencyService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_EVENTS, groupId = CONSUMER_GROUP)
    public void consume(String payload) {
        log.info("Received payment event payload: {}", payload);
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
                log.warn("Payment failed for order {}. Reason: {}. Cancelling order.", orderId, reason);
                orderService.transitionStatus(orderId, OrderStatus.CANCELLED);
            } else {
                String txnId = node.get("transactionId").asText();
                log.info("Payment successful for order {} with transaction {}. Confirming order.", orderId, txnId);
                orderService.transitionStatus(orderId, OrderStatus.CONFIRMED);
            }
        } catch (Exception e) {
            log.error("Error processing payment event payload: {}", payload, e);
        }
    }
}
