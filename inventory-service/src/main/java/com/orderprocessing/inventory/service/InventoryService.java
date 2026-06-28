package com.orderprocessing.inventory.service;

import com.orderprocessing.inventory.entity.Stock;
import com.orderprocessing.inventory.repository.StockRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final StockRepository stockRepository;

    public InventoryService(StockRepository stockRepository) {
        this.stockRepository = stockRepository;
    }

    @Transactional
    public void reserveStock(String productId, Integer quantity) {
        log.info("Attempting to reserve {} units of stock for product {}", quantity, productId);
        
        Stock stock = stockRepository.findById(productId)
                .orElseThrow(() -> new IllegalArgumentException("Product not found in stock: " + productId));

        if (stock.getQuantity() < quantity) {
            log.warn("Insufficient stock for product {}. Requested: {}, Available: {}", productId, quantity, stock.getQuantity());
            throw new IllegalArgumentException("Insufficient stock for product: " + productId);
        }

        stock.setQuantity(stock.getQuantity() - quantity);
        stock.setReservedQuantity(stock.getReservedQuantity() + quantity);
        
        stockRepository.save(stock);
        log.info("Reserved {} units for product {}. New available: {}, reserved: {}", 
                quantity, productId, stock.getQuantity(), stock.getReservedQuantity());
    }

    @Transactional
    public void releaseStock(String productId, Integer quantity) {
        log.info("Releasing {} units of stock for product {}", quantity, productId);
        
        Stock stock = stockRepository.findById(productId)
                .orElseThrow(() -> new IllegalArgumentException("Product not found in stock: " + productId));

        stock.setReservedQuantity(Math.max(0, stock.getReservedQuantity() - quantity));
        stock.setQuantity(stock.getQuantity() + quantity);

        stockRepository.save(stock);
        log.info("Released {} units for product {}. New available: {}, reserved: {}", 
                quantity, productId, stock.getQuantity(), stock.getReservedQuantity());
    }
}
