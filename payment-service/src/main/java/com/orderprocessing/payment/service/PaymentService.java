package com.orderprocessing.payment.service;

import com.orderprocessing.payment.entity.PaymentTransaction;
import com.orderprocessing.payment.repository.PaymentTransactionRepository;
import com.orderprocessing.payment.strategy.PaymentStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final Map<String, PaymentStrategy> strategies;
    private final PaymentTransactionRepository transactionRepository;

    public PaymentService(Map<String, PaymentStrategy> strategies, PaymentTransactionRepository transactionRepository) {
        this.strategies = strategies;
        this.transactionRepository = transactionRepository;
    }

    @Transactional
    public String processPayment(Long orderId, String customerId, BigDecimal amount, String paymentMethod) {
        String method = (paymentMethod == null || paymentMethod.isBlank()) ? "CARD" : paymentMethod.toUpperCase();
        String beanName = method.toLowerCase() + "PaymentStrategy";

        PaymentStrategy strategy = strategies.get(beanName);
        if (strategy == null) {
            log.error("Unsupported payment strategy: {} (expected bean: {})", paymentMethod, beanName);
            throw new IllegalArgumentException("Unsupported payment method: " + paymentMethod);
        }

        log.info("Resolved strategy bean: {} for method {}", beanName, method);

        PaymentTransaction transaction = PaymentTransaction.builder()
                .orderId(orderId)
                .customerId(customerId)
                .amount(amount)
                .paymentMethod(method)
                .createdAt(LocalDateTime.now())
                .build();

        try {
            strategy.process(orderId, customerId, amount);

            String txnId = UUID.randomUUID().toString();
            transaction.setStatus("SUCCESS");
            transaction.setTransactionId(txnId);
            transactionRepository.save(transaction);
            
            log.info("Saved successful payment transaction {} for order {}", txnId, orderId);
            return txnId;
        } catch (Exception e) {
            log.warn("Payment failed for order {}. Recording failure in database.", orderId, e);
            transaction.setStatus("FAILED");
            transactionRepository.save(transaction);
            throw e;
        }
    }
}
