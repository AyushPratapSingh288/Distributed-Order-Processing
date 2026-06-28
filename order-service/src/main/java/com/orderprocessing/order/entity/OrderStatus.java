package com.orderprocessing.order.entity;

public enum OrderStatus {
    CREATED,
    PENDING_PAYMENT,
    CONFIRMED,
    CANCELLED;

    public boolean canTransitionTo(OrderStatus nextStatus) {
        return switch (this) {
            case CREATED -> nextStatus == PENDING_PAYMENT || nextStatus == CANCELLED;
            case PENDING_PAYMENT -> nextStatus == CONFIRMED || nextStatus == CANCELLED;
            case CONFIRMED, CANCELLED -> false; // Terminal states
        };
    }
}
