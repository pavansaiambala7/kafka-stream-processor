package com.pavan.kafka.order;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import org.springframework.data.domain.Limit;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService service;
    private final OrderRepository orders;

    public OrderController(OrderService service, OrderRepository orders) {
        this.service = service;
        this.orders = orders;
    }

    /** Places an order. Returns 202: the saga decides later whether it is confirmed or cancelled. */
    @PostMapping
    public ResponseEntity<Order> create(@Valid @RequestBody CreateOrderRequest request) {
        Order order = service.create(request);
        return ResponseEntity.accepted().location(URI.create("/orders/" + order.getOrderId())).body(order);
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Order> get(@PathVariable String orderId) {
        return ResponseEntity.of(orders.findById(orderId));
    }

    @GetMapping
    public List<Order> list(@RequestParam(required = false) String status,
            @RequestParam(defaultValue = "20") int limit) {
        Limit max = Limit.of(Math.min(limit, 200));
        return status == null ? orders.findAllByOrderByCreatedAtDesc(max)
                : orders.findByStatusOrderByCreatedAtDesc(status, max);
    }
}
