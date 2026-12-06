package com.pavan.kafka.inventory;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface StockRepository extends JpaRepository<Stock, String> {

    /**
     * Takes stock only if enough is left, in one atomic UPDATE. Two orders for
     * the last unit can never both succeed, even across many instances,
     * without any explicit locking.
     *
     * @return 1 if reserved, 0 if not enough stock (or unknown item)
     */
    @Modifying(clearAutomatically = true)
    @Query("UPDATE Stock s SET s.available = s.available - :qty WHERE s.item = :item AND s.available >= :qty")
    int tryReserve(@Param("item") String item, @Param("qty") int qty);

    @Modifying(clearAutomatically = true)
    @Query("UPDATE Stock s SET s.available = s.available + :qty WHERE s.item = :item")
    int release(@Param("item") String item, @Param("qty") int qty);

    @Modifying(clearAutomatically = true)
    @Query("UPDATE Stock s SET s.available = LEAST(s.available + :qty, :max)")
    int restockAll(@Param("qty") int qty, @Param("max") int max);
}
