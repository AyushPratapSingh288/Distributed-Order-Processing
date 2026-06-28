package com.orderprocessing.order.dto;

import java.util.List;

public class OrderRequest {
    private String customerId;
    private String paymentMethod;
    private List<OrderItemRequest> items;

    public OrderRequest() {}

    public OrderRequest(String customerId, String paymentMethod, List<OrderItemRequest> items) {
        this.customerId = customerId;
        this.paymentMethod = paymentMethod;
        this.items = items;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getPaymentMethod() {
        return paymentMethod;
    }

    public void setPaymentMethod(String paymentMethod) {
        this.paymentMethod = paymentMethod;
    }

    public List<OrderItemRequest> getItems() {
        return items;
    }

    public void setItems(List<OrderItemRequest> items) {
        this.items = items;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String customerId;
        private String paymentMethod;
        private List<OrderItemRequest> items;

        public Builder customerId(String customerId) {
            this.customerId = customerId;
            return this;
        }

        public Builder paymentMethod(String paymentMethod) {
            this.paymentMethod = paymentMethod;
            return this;
        }

        public Builder items(List<OrderItemRequest> items) {
            this.items = items;
            return this;
        }

        public OrderRequest build() {
            return new OrderRequest(customerId, paymentMethod, items);
        }
    }
}
