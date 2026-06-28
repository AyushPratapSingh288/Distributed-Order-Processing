package com.orderprocessing.payment.strategy;

import java.math.BigDecimal;

public interface PaymentStrategy {
    void process(Long orderId, String customerId, BigDecimal amount);
}
