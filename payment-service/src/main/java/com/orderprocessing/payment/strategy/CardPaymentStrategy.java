package com.orderprocessing.payment.strategy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component("cardPaymentStrategy")
public class CardPaymentStrategy implements PaymentStrategy {

    private static final Logger log = LoggerFactory.getLogger(CardPaymentStrategy.class);

    @Override
    public void process(Long orderId, String customerId, BigDecimal amount) {
        log.info("Processing Card payment for order {} and customer {} of amount ${}", orderId, customerId, amount);

        if ("fail_payment".equals(customerId) || "fail_card".equals(customerId)) {
            log.warn("Simulated payment processor rejection for Card payment, order {}", orderId);
            throw new RuntimeException("Card transaction rejected by issuing bank");
        }

        if ("timeout_payment".equals(customerId)) {
            log.info("Simulating payment gateway gateway timeout (5s delay) for order {}", orderId);
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new RuntimeException("Card payment transaction timed out");
        }

        log.info("Card payment successfully processed for order {}", orderId);
    }
}
