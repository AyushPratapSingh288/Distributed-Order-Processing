package com.orderprocessing.common.event;

import java.time.LocalDateTime;
import java.util.UUID;

public class InventoryReservationFailedEvent {
    private UUID eventId;
    private Long orderId;
    private String reason;
    private LocalDateTime createdAt;

    public InventoryReservationFailedEvent() {}

    public InventoryReservationFailedEvent(UUID eventId, Long orderId, String reason, LocalDateTime createdAt) {
        this.eventId = eventId;
        this.orderId = orderId;
        this.reason = reason;
        this.createdAt = createdAt;
    }

    public UUID getEventId() {
        return eventId;
    }

    public void setEventId(UUID eventId) {
        this.eventId = eventId;
    }

    public Long getOrderId() {
        return orderId;
    }

    public void setOrderId(Long orderId) {
        this.orderId = orderId;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private UUID eventId;
        private Long orderId;
        private String reason;
        private LocalDateTime createdAt;

        public Builder eventId(UUID eventId) {
            this.eventId = eventId;
            return this;
        }

        public Builder orderId(Long orderId) {
            this.orderId = orderId;
            return this;
        }

        public Builder reason(String reason) {
            this.reason = reason;
            return this;
        }

        public Builder createdAt(LocalDateTime createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public InventoryReservationFailedEvent build() {
            return new InventoryReservationFailedEvent(eventId, orderId, reason, createdAt);
        }
    }
}
