package com.orderprocessing.payment.strategy;

import com.orderprocessing.payment.entity.PaymentTransaction;
import com.orderprocessing.payment.repository.PaymentTransactionRepository;
import com.orderprocessing.payment.service.PaymentService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class PaymentStrategyTest {

    private PaymentService paymentService;
    private PaymentTransactionRepository transactionRepository;
    private CardPaymentStrategy cardStrategy;
    private WalletPaymentStrategy walletStrategy;

    @BeforeEach
    public void setUp() {
        transactionRepository = mock(PaymentTransactionRepository.class);
        cardStrategy = new CardPaymentStrategy();
        walletStrategy = new WalletPaymentStrategy();

        Map<String, PaymentStrategy> strategies = new HashMap<>();
        strategies.put("cardPaymentStrategy", cardStrategy);
        strategies.put("walletPaymentStrategy", walletStrategy);

        paymentService = new PaymentService(strategies, transactionRepository);
    }

    @Test
    public void testCardPaymentSuccess() {
        String txnId = paymentService.processPayment(1L, "cust123", BigDecimal.TEN, "CARD");
        
        assertNotNull(txnId);
        verify(transactionRepository, times(1)).save(argThat(tx -> 
            tx.getStatus().equals("SUCCESS") && tx.getPaymentMethod().equals("CARD")
        ));
    }

    @Test
    public void testWalletPaymentSuccess() {
        String txnId = paymentService.processPayment(2L, "cust123", BigDecimal.TEN, "WALLET");
        
        assertNotNull(txnId);
        verify(transactionRepository, times(1)).save(argThat(tx -> 
            tx.getStatus().equals("SUCCESS") && tx.getPaymentMethod().equals("WALLET")
        ));
    }

    @Test
    public void testCardPaymentFailure() {
        assertThrows(RuntimeException.class, () -> {
            paymentService.processPayment(3L, "fail_payment", BigDecimal.TEN, "CARD");
        });

        verify(transactionRepository, times(1)).save(argThat(tx -> 
            tx.getStatus().equals("FAILED") && tx.getPaymentMethod().equals("CARD")
        ));
    }

    @Test
    public void testWalletPaymentFailure() {
        assertThrows(RuntimeException.class, () -> {
            paymentService.processPayment(4L, "fail_payment", BigDecimal.TEN, "WALLET");
        });

        verify(transactionRepository, times(1)).save(argThat(tx -> 
            tx.getStatus().equals("FAILED") && tx.getPaymentMethod().equals("WALLET")
        ));
    }

    @Test
    public void testInvalidStrategy() {
        assertThrows(IllegalArgumentException.class, () -> {
            paymentService.processPayment(5L, "cust123", BigDecimal.TEN, "CRYPTO");
        });
    }
}
