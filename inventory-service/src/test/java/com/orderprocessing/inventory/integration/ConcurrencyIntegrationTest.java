package com.orderprocessing.inventory.integration;

import com.orderprocessing.inventory.entity.Stock;
import com.orderprocessing.inventory.repository.StockRepository;
import com.orderprocessing.inventory.service.InventoryService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest
@Testcontainers
public class ConcurrencyIntegrationTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0")
            .withDatabaseName("inventory_db")
            .withUsername("root")
            .withPassword("password");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", mysql::getJdbcUrl);
        registry.add("spring.datasource.username", mysql::getUsername);
        registry.add("spring.datasource.password", mysql::getPassword);
    }

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private StockRepository stockRepository;

    private static final String PRODUCT_ID = "CONCUR_PROD";

    @BeforeEach
    public void setUp() {
        stockRepository.deleteAll();
        
        // Initialize stock with 10 units
        Stock stock = Stock.builder()
                .id(PRODUCT_ID)
                .quantity(10)
                .reservedQuantity(0)
                .version(0)
                .build();
        stockRepository.save(stock);
    }

    @Test
    public void testConcurrentStockReservation() throws InterruptedException {
        int numberOfThreads = 15;
        ExecutorService executorService = Executors.newFixedThreadPool(numberOfThreads);
        CountDownLatch latch = new CountDownLatch(1);
        
        AtomicInteger successCounter = new AtomicInteger(0);
        AtomicInteger failureCounter = new AtomicInteger(0);

        List<Callable<Void>> tasks = new ArrayList<>();
        
        for (int i = 0; i < numberOfThreads; i++) {
            tasks.add(() -> {
                // Wait for the latch to countdown to ensure all threads shoot simultaneously
                latch.await();
                try {
                    // Try to reserve 1 unit of stock
                    inventoryService.reserveStock(PRODUCT_ID, 1);
                    successCounter.incrementAndGet();
                } catch (Exception e) {
                    failureCounter.incrementAndGet();
                }
                return null;
            });
        }

        // Submit all tasks to the executor
        List<Future<Void>> futures = new ArrayList<>();
        for (var task : tasks) {
            futures.add(executorService.submit(task));
        }

        // Release latch to start all threads simultaneously
        latch.countDown();

        // Wait for all threads to complete
        executorService.shutdown();
        executorService.awaitTermination(10, TimeUnit.SECONDS);

        // Fetch final stock state
        Stock finalStock = stockRepository.findById(PRODUCT_ID).orElseThrow();

        // Assertions
        System.out.println("Successful Reservations: " + successCounter.get());
        System.out.println("Failed Reservations (Stock Out / Lock Failure): " + failureCounter.get());
        System.out.println("Final Stock Available Quantity: " + finalStock.getQuantity());
        System.out.println("Final Stock Reserved Quantity: " + finalStock.getReservedQuantity());

        // Ensure that exactly 10 units were reserved and quantity never fell below 0 (no overselling)
        assertEquals(10, successCounter.get(), "Exactly 10 reservations must succeed");
        assertEquals(5, failureCounter.get(), "Exactly 5 reservations must fail");
        assertEquals(0, finalStock.getQuantity(), "Final stock quantity must be exactly 0");
        assertEquals(10, finalStock.getReservedQuantity(), "Final reserved quantity must be exactly 10");
    }
}
