package com.pavan.kafka.payment;

import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface FlaggedCustomerRepository extends JpaRepository<FlaggedCustomer, String> {

    List<FlaggedCustomer> findByFlaggedUntilAfter(Instant now);
}
