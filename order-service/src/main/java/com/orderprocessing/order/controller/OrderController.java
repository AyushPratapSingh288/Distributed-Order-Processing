package com.orderprocessing.order.controller;
import com.orderprocessing.order.dto.OrderRequest;import com.orderprocessing.order.dto.OrderResponse;import com.orderprocessing.order.service.OrderService;import jakarta.validation.Valid;import org.slf4j.Logger;import org.slf4j.LoggerFactory;import org.springframework.http.HttpStatus;import org.springframework.http.ResponseEntity;import org.springframework.security.core.Authentication;import org.springframework.web.bind.annotation.*;
@RestController @RequestMapping("/orders") public class OrderController {
 private static final Logger log=LoggerFactory.getLogger(OrderController.class);private final OrderService service;
 public OrderController(OrderService service){this.service=service;}
 @PostMapping public ResponseEntity<OrderResponse> createOrder(@Valid @RequestBody OrderRequest request,Authentication auth){if(!isAdmin(auth)&&!auth.getName().equals(request.getCustomerId()))return ResponseEntity.status(HttpStatus.FORBIDDEN).build();log.info("Creating order for customer {}",request.getCustomerId());return ResponseEntity.status(HttpStatus.ACCEPTED).body(service.createOrder(request));}
 @GetMapping("/{id}") public ResponseEntity<OrderResponse> getOrderById(@PathVariable Long id,Authentication auth){try{OrderResponse response=service.getOrderById(id);if(!isAdmin(auth)&&!auth.getName().equals(response.getCustomerId()))return ResponseEntity.status(HttpStatus.FORBIDDEN).build();return ResponseEntity.ok(response);}catch(IllegalArgumentException ex){return ResponseEntity.notFound().build();}}
 private boolean isAdmin(Authentication auth){return auth.getAuthorities().stream().anyMatch(a->a.getAuthority().equals("ROLE_ADMIN"));}
}
