package com.orderprocessing.inventory.service;

import com.orderprocessing.common.event.OrderCreatedEvent;
import com.orderprocessing.inventory.entity.StockReservation;
import com.orderprocessing.inventory.repository.StockReservationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventorySagaService {

    private static final Logger log = LoggerFactory.getLogger(InventorySagaService.class);

    private final InventoryService inventoryService;
    private final StockReservationRepository reservationRepository;

    public InventorySagaService(InventoryService inventoryService, StockReservationRepository reservationRepository) {
        this.inventoryService = inventoryService;
        this.reservationRepository = reservationRepository;
    }

    @Transactional
    public void executeReservation(OrderCreatedEvent event) {
        log.info("Starting stock reservation transaction for order {}", event.getOrderId());
        for (var item : event.getItems()) {
            inventoryService.reserveStock(item.getProductId(), item.getQuantity());
            
            StockReservation reservation = StockReservation.builder()
                    .orderId(event.getOrderId())
                    .productId(item.getProductId())
                    .quantity(item.getQuantity())
                    .status("RESERVED")
                    .build();
            reservationRepository.save(reservation);
        }
        log.info("Stock reservation database updates committed for order {}", event.getOrderId());
    }

    @Transactional
    public void executeCompensation(Long orderId) {
        log.info("Starting stock release compensation transaction for order {}", orderId);
        var reservations = reservationRepository.findByOrderIdAndStatus(orderId, "RESERVED");
        
        if (reservations.isEmpty()) {
            log.warn("No active reservations found for order {}", orderId);
            return;
        }

        for (StockReservation res : reservations) {
            inventoryService.releaseStock(res.getProductId(), res.getQuantity());
            res.setStatus("RELEASED");
            reservationRepository.save(res);
        }
        log.info("Stock release compensation updates committed for order {}", orderId);
    }
}
