package com.orderprocessing.order.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderprocessing.common.dto.OrderItemDto;
import com.orderprocessing.common.event.OrderCreatedEvent;
import com.orderprocessing.order.dto.OrderRequest;
import com.orderprocessing.order.dto.OrderResponse;
import com.orderprocessing.order.entity.Order;
import com.orderprocessing.order.entity.OrderItem;
import com.orderprocessing.order.entity.OrderStatus;
import com.orderprocessing.order.entity.OutboxEvent;
import com.orderprocessing.order.repository.OrderRepository;
import com.orderprocessing.order.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    public OrderService(OrderRepository orderRepository, OutboxEventRepository outboxEventRepository, ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public OrderResponse createOrder(OrderRequest request) {
        log.info("Creating order for customer: {}", request.getCustomerId());

        if (request.getItems() == null || request.getItems().isEmpty()) {
            throw new IllegalArgumentException("Order must contain at least one item");
        }

        BigDecimal totalAmount = request.getItems().stream()
                .map(item -> item.getPrice().multiply(BigDecimal.valueOf(item.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        Order order = Order.builder()
                .customerId(request.getCustomerId())
                .totalAmount(totalAmount)
                .status(OrderStatus.CREATED)
                .createdAt(LocalDateTime.now())
                .build();

        for (var itemReq : request.getItems()) {
            OrderItem item = OrderItem.builder()
                    .productId(itemReq.getProductId())
                    .quantity(itemReq.getQuantity())
                    .price(itemReq.getPrice())
                    .build();
            order.addItem(item);
        }

        Order savedOrder = orderRepository.save(order);

        List<OrderItemDto> eventItems = savedOrder.getItems().stream()
                .map(item -> OrderItemDto.builder()
                        .productId(item.getProductId())
                        .quantity(item.getQuantity())
                        .price(item.getPrice())
                        .build())
                .collect(Collectors.toList());

        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(savedOrder.getId())
                .customerId(savedOrder.getCustomerId())
                .totalAmount(savedOrder.getTotalAmount())
                .items(eventItems)
                .paymentMethod(request.getPaymentMethod())
                .createdAt(LocalDateTime.now())
                .build();

        try {
            String payload = objectMapper.writeValueAsString(event);
            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .id(event.getEventId())
                    .aggregateType("Order")
                    .aggregateId(savedOrder.getId().toString())
                    .eventType("OrderCreatedEvent")
                    .payload(payload)
                    .published(false)
                    .createdAt(LocalDateTime.now())
                    .build();

            outboxEventRepository.save(outboxEvent);
            log.info("Saved OrderCreatedEvent to outbox for order id: {}", savedOrder.getId());
        } catch (Exception e) {
            log.error("Failed to write order created event to outbox", e);
            throw new RuntimeException("Could not create order due to event serialization failure", e);
        }

        return mapToResponse(savedOrder);
    }

    @Transactional
    public void transitionStatus(Long orderId, OrderStatus nextStatus) {
        log.info("Attempting to transition order {} to status {}", orderId, nextStatus);
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("Order not found: " + orderId));

        if (!order.getStatus().canTransitionTo(nextStatus)) {
            log.warn("Invalid transition: Cannot change order {} status from {} to {}", 
                    orderId, order.getStatus(), nextStatus);
            throw new IllegalStateException("Cannot transition order status from " + order.getStatus() + " to " + nextStatus);
        }

        order.setStatus(nextStatus);
        orderRepository.save(order);
        log.info("Successfully transitioned order {} status to {}", orderId, nextStatus);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrderById(Long orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("Order not found: " + orderId));
        return mapToResponse(order);
    }

    private OrderResponse mapToResponse(Order order) {
        return OrderResponse.builder()
                .orderId(order.getId())
                .customerId(order.getCustomerId())
                .totalAmount(order.getTotalAmount())
                .status(order.getStatus())
                .createdAt(order.getCreatedAt())
                .build();
    }
}
