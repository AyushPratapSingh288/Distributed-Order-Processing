package com.orderprocessing.payment.strategy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component("walletPaymentStrategy")
public class WalletPaymentStrategy implements PaymentStrategy {

    private static final Logger log = LoggerFactory.getLogger(WalletPaymentStrategy.class);

    @Override
    public void process(Long orderId, String customerId, BigDecimal amount) {
        log.info("Processing Wallet payment for order {} and customer {} of amount ${}", orderId, customerId, amount);

        if ("fail_payment".equals(customerId) || "fail_wallet".equals(customerId)) {
            log.warn("Simulated payment processor rejection for Wallet payment, order {}", orderId);
            throw new RuntimeException("Insufficient wallet balance");
        }

        log.info("Wallet payment successfully processed for order {}", orderId);
    }
}
