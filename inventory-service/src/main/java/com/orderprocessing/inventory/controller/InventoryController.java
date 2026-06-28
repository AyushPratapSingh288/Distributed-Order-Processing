package com.orderprocessing.inventory.controller;

import com.orderprocessing.inventory.entity.Stock;
import com.orderprocessing.inventory.repository.StockRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/inventory")
public class InventoryController {

    private static final Logger log = LoggerFactory.getLogger(InventoryController.class);

    private final StockRepository stockRepository;

    public InventoryController(StockRepository stockRepository) {
        this.stockRepository = stockRepository;
    }

    @PostMapping("/stock")
    public ResponseEntity<Stock> createOrUpdateStock(@RequestBody Stock stock) {
        log.info("Updating stock details for product {}: quantity={}, reserved={}", 
                stock.getId(), stock.getQuantity(), stock.getReservedQuantity());
        Stock saved = stockRepository.save(stock);
        return ResponseEntity.ok(saved);
    }

    @GetMapping("/stock/{productId}")
    public ResponseEntity<Stock> getStock(@PathVariable String productId) {
        return stockRepository.findById(productId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
