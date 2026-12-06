package com.pavan.kafka.inventory;

import com.pavan.kafka.common.events.InventoryEvent;
import com.pavan.kafka.common.events.OrderEvent;
import com.pavan.kafka.common.events.Topics;
import com.pavan.kafka.common.outbox.Outbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The inventory side of the saga:
 * <ul>
 *   <li>new order → reserve stock → STOCK_RESERVED, or STOCK_REJECTED if there is not enough</li>
 *   <li>payment failed → put the stock back → STOCK_RELEASED (the compensating action)</li>
 *   <li>payment completed → the reservation is final</li>
 * </ul>
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final StockRepository stock;
    private final ReservationRepository reservations;
    private final Outbox outbox;
    private final int restockAmount;
    private final int maxStock;

    public InventoryService(StockRepository stock, ReservationRepository reservations, Outbox outbox,
            @Value("${inventory.restock-amount:20}") int restockAmount,
            @Value("${inventory.max-stock:300}") int maxStock) {
        this.stock = stock;
        this.reservations = reservations;
        this.outbox = outbox;
        this.restockAmount = restockAmount;
        this.maxStock = maxStock;
    }

    @Transactional
    public void reserve(OrderEvent order) {
        if (reservations.existsById(order.orderId())) {
            return; // already handled this order
        }
        if (stock.tryReserve(order.item(), order.quantity()) == 1) {
            reservations.save(new Reservation(order.orderId(), order.item(), order.quantity()));
            outbox.publish(Topics.INVENTORY_EVENTS, order.orderId(),
                    InventoryEvent.of(InventoryEvent.Type.STOCK_RESERVED, order, null));
            log.info("Reserved {} x {} for {}", order.quantity(), order.item(), order.orderId());
        } else {
            String reason = stock.existsById(order.item()) ? "out of stock: " + order.item()
                    : "unknown item: " + order.item();
            outbox.publish(Topics.INVENTORY_EVENTS, order.orderId(),
                    InventoryEvent.of(InventoryEvent.Type.STOCK_REJECTED, order, reason));
            log.info("Rejected {}: {}", order.orderId(), reason);
        }
    }

    /** Compensation: the order will not be paid, so its stock goes back. */
    @Transactional
    public void release(String orderId, String customerId, String reason) {
        Reservation r = reservations.findById(orderId)
                .orElseThrow(() -> new IllegalStateException("No reservation yet for " + orderId));
        if (r.getStatus() != Reservation.Status.RESERVED) {
            return;
        }
        stock.release(r.getItem(), r.getQuantity());
        r.setStatus(Reservation.Status.RELEASED);
        OrderEvent order = new OrderEvent(null, orderId, customerId, null, r.getItem(), r.getQuantity(), null, null,
                null, null, null, null, null);
        outbox.publish(Topics.INVENTORY_EVENTS, orderId,
                InventoryEvent.of(InventoryEvent.Type.STOCK_RELEASED, order, reason));
        log.info("Released {} x {} for {} ({})", r.getQuantity(), r.getItem(), orderId, reason);
    }

    @Transactional
    public void commit(String orderId) {
        reservations.findById(orderId)
                .filter(r -> r.getStatus() == Reservation.Status.RESERVED)
                .ifPresent(r -> r.setStatus(Reservation.Status.COMMITTED));
    }

    /** Simulates deliveries from suppliers so the demo keeps running. */
    @Scheduled(fixedDelayString = "${inventory.restock-interval-ms:60000}")
    @Transactional
    public void restock() {
        stock.restockAll(restockAmount, maxStock);
    }
}
