package com.orderprocessing.inventory.service;

import com.orderprocessing.inventory.entity.Stock;
import com.orderprocessing.inventory.repository.StockRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class InventoryServiceTest {

    private InventoryService inventoryService;
    private StockRepository stockRepository;

    @BeforeEach
    public void setUp() {
        stockRepository = mock(StockRepository.class);
        inventoryService = new InventoryService(stockRepository);
    }

    @Test
    public void testReserveStockSuccess() {
        Stock stock = new Stock("PROD1", 100, 10, 1);
        when(stockRepository.findById("PROD1")).thenReturn(Optional.of(stock));

        inventoryService.reserveStock("PROD1", 20);

        assertEquals(80, stock.getQuantity());
        assertEquals(30, stock.getReservedQuantity());
        verify(stockRepository, times(1)).save(stock);
    }

    @Test
    public void testReserveStockInsufficient() {
        Stock stock = new Stock("PROD2", 10, 0, 1);
        when(stockRepository.findById("PROD2")).thenReturn(Optional.of(stock));

        assertThrows(IllegalArgumentException.class, () -> {
            inventoryService.reserveStock("PROD2", 15);
        });

        verify(stockRepository, never()).save(any());
    }

    @Test
    public void testReleaseStockSuccess() {
        Stock stock = new Stock("PROD3", 50, 20, 1);
        when(stockRepository.findById("PROD3")).thenReturn(Optional.of(stock));

        inventoryService.releaseStock("PROD3", 15);

        assertEquals(65, stock.getQuantity());
        assertEquals(5, stock.getReservedQuantity());
        verify(stockRepository, times(1)).save(stock);
    }
}
