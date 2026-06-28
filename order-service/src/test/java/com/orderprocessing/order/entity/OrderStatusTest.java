package com.orderprocessing.order.entity;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class OrderStatusTest {

    @Test
    public void testValidTransitions() {
        assertTrue(OrderStatus.CREATED.canTransitionTo(OrderStatus.PENDING_PAYMENT));
        assertTrue(OrderStatus.CREATED.canTransitionTo(OrderStatus.CANCELLED));
        
        assertTrue(OrderStatus.PENDING_PAYMENT.canTransitionTo(OrderStatus.CONFIRMED));
        assertTrue(OrderStatus.PENDING_PAYMENT.canTransitionTo(OrderStatus.CANCELLED));
    }

    @Test
    public void testInvalidTransitions() {
        assertFalse(OrderStatus.CREATED.canTransitionTo(OrderStatus.CONFIRMED));
        
        assertFalse(OrderStatus.PENDING_PAYMENT.canTransitionTo(OrderStatus.CREATED));
        
        assertFalse(OrderStatus.CONFIRMED.canTransitionTo(OrderStatus.CANCELLED));
        assertFalse(OrderStatus.CONFIRMED.canTransitionTo(OrderStatus.PENDING_PAYMENT));
        
        assertFalse(OrderStatus.CANCELLED.canTransitionTo(OrderStatus.CREATED));
        assertFalse(OrderStatus.CANCELLED.canTransitionTo(OrderStatus.CONFIRMED));
    }
}
