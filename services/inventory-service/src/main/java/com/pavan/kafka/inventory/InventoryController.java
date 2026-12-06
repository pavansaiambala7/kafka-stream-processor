package com.pavan.kafka.inventory;

import java.util.List;
import org.springframework.data.domain.Sort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class InventoryController {

    private final StockRepository stock;
    private final ReservationRepository reservations;

    public InventoryController(StockRepository stock, ReservationRepository reservations) {
        this.stock = stock;
        this.reservations = reservations;
    }

    @GetMapping("/inventory")
    public List<Stock> stock() {
        return stock.findAll(Sort.by("item"));
    }

    @GetMapping("/reservations/{orderId}")
    public ResponseEntity<Reservation> reservation(@PathVariable String orderId) {
        return ResponseEntity.of(reservations.findById(orderId));
    }
}
