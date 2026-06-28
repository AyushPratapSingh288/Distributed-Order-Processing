package com.orderprocessing.inventory.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderprocessing.common.event.InventoryReservationFailedEvent;
import com.orderprocessing.common.event.InventoryReservedEvent;
import com.orderprocessing.common.event.KafkaTopics;
import com.orderprocessing.common.event.OrderCreatedEvent;
import com.orderprocessing.inventory.service.IdempotencyService;
import com.orderprocessing.inventory.service.InventorySagaService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.UUID;

@Component
public class OrderCreatedConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedConsumer.class);
    private static final String CONSUMER_GROUP = "inventory-service-order-group";

    private final InventorySagaService sagaService;
    private final IdempotencyService idempotencyService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public OrderCreatedConsumer(InventorySagaService sagaService, IdempotencyService idempotencyService, KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.sagaService = sagaService;
        this.idempotencyService = idempotencyService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.ORDER_EVENTS, groupId = CONSUMER_GROUP)
    public void consume(String payload) {
        log.info("Received order created event payload in inventory service: {}", payload);
        OrderCreatedEvent event = null;
        try {
            event = objectMapper.readValue(payload, OrderCreatedEvent.class);
            
            if (!idempotencyService.isUnique(CONSUMER_GROUP, event.getEventId())) {
                log.info("Event {} has already been processed by consumer group {}. Ignoring.", event.getEventId(), CONSUMER_GROUP);
                return;
            }

            try {
                sagaService.executeReservation(event);

                InventoryReservedEvent successEvent = InventoryReservedEvent.builder()
                        .eventId(UUID.randomUUID())
                        .orderId(event.getOrderId())
                        .customerId(event.getCustomerId())
                        .totalAmount(event.getTotalAmount())
                        .paymentMethod(event.getPaymentMethod())
                        .createdAt(LocalDateTime.now())
                        .build();

                String successPayload = objectMapper.writeValueAsString(successEvent);
                kafkaTemplate.send(KafkaTopics.INVENTORY_EVENTS, event.getOrderId().toString(), successPayload).get();
                log.info("Published InventoryReservedEvent for order {}", event.getOrderId());

            } catch (Exception e) {
                log.error("Stock reservation failed for order {}. Emitting compensation failure event.", event.getOrderId(), e);

                InventoryReservationFailedEvent failureEvent = InventoryReservationFailedEvent.builder()
                        .eventId(UUID.randomUUID())
                        .orderId(event.getOrderId())
                        .reason(e.getMessage() != null ? e.getMessage() : "Optimistic locking conflict / Stock unavailable")
                        .createdAt(LocalDateTime.now())
                        .build();

                String failurePayload = objectMapper.writeValueAsString(failureEvent);
                kafkaTemplate.send(KafkaTopics.INVENTORY_EVENTS, event.getOrderId().toString(), failurePayload).get();
                log.info("Published InventoryReservationFailedEvent for order {}", event.getOrderId());
            }

        } catch (Exception e) {
            log.error("Error reading order created event payload", e);
        }
    }
}
