package com.pavan.kafka.inventory;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "stock")
public class Stock {

    @Id
    private String item;
    private int available;

    protected Stock() {
    }

    public String getItem() {
        return item;
    }

    public int getAvailable() {
        return available;
    }
}
