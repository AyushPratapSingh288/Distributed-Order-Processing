package com.orderprocessing.payment.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderprocessing.common.event.KafkaTopics;
import com.orderprocessing.common.event.PaymentFailedEvent;
import com.orderprocessing.common.event.PaymentProcessedEvent;
import com.orderprocessing.payment.service.IdempotencyService;
import com.orderprocessing.payment.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.UUID;

@Component
public class InventoryReservedConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryReservedConsumer.class);
    private static final String CONSUMER_GROUP = "payment-service-inventory-group";

    private final PaymentService paymentService;
    private final IdempotencyService idempotencyService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public InventoryReservedConsumer(PaymentService paymentService, IdempotencyService idempotencyService, KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.paymentService = paymentService;
        this.idempotencyService = idempotencyService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_EVENTS, groupId = CONSUMER_GROUP)
    public void consume(String payload) {
        log.info("Received inventory event payload in payment service: {}", payload);
        try {
            JsonNode node = objectMapper.readTree(payload);

            if (node.has("reason")) {
                log.debug("Inventory event is a failure event. Skipping payment processing.");
                return;
            }

            UUID eventId = UUID.fromString(node.get("eventId").asText());
            Long orderId = node.get("orderId").asLong();
            String customerId = node.get("customerId").asText();
            double amount = node.get("totalAmount").asDouble();
            String paymentMethod = node.get("paymentMethod").asText();

            if (!idempotencyService.isUnique(CONSUMER_GROUP, eventId)) {
                log.info("Event {} has already been processed by consumer group {}. Ignoring.", eventId, CONSUMER_GROUP);
                return;
            }

            java.math.BigDecimal totalAmount = java.math.BigDecimal.valueOf(amount);

            try {
                String txnId = paymentService.processPayment(orderId, customerId, totalAmount, paymentMethod);

                PaymentProcessedEvent processedEvent = PaymentProcessedEvent.builder()
                        .eventId(UUID.randomUUID())
                        .orderId(orderId)
                        .customerId(customerId)
                        .amount(totalAmount)
                        .transactionId(txnId)
                        .paymentMethod(paymentMethod)
                        .createdAt(LocalDateTime.now())
                        .build();

                String successPayload = objectMapper.writeValueAsString(processedEvent);
                kafkaTemplate.send(KafkaTopics.PAYMENT_EVENTS, orderId.toString(), successPayload).get();
                log.info("Published PaymentProcessedEvent for order {}", orderId);

            } catch (Exception e) {
                log.error("Payment failed for order {}. Emitting payment failure event.", orderId, e);

                PaymentFailedEvent failedEvent = PaymentFailedEvent.builder()
                        .eventId(UUID.randomUUID())
                        .orderId(orderId)
                        .customerId(customerId)
                        .amount(totalAmount)
                        .reason(e.getMessage() != null ? e.getMessage() : "Unknown payment gateway error")
                        .createdAt(LocalDateTime.now())
                        .build();

                String failurePayload = objectMapper.writeValueAsString(failedEvent);
                kafkaTemplate.send(KafkaTopics.PAYMENT_EVENTS, orderId.toString(), failurePayload).get();
                log.info("Published PaymentFailedEvent for order {}", orderId);
            }

        } catch (Exception e) {
            log.error("Error reading inventory reserved event payload", e);
        }
    }
}
