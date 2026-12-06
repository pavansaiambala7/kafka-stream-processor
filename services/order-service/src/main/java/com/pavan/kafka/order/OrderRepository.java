package com.pavan.kafka.order;

import java.util.List;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<Order, String> {

    List<Order> findByStatusOrderByCreatedAtDesc(String status, Limit limit);

    List<Order> findAllByOrderByCreatedAtDesc(Limit limit);
}
