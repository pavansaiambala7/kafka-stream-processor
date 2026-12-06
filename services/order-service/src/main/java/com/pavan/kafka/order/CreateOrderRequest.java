package com.pavan.kafka.order;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;

public record CreateOrderRequest(
        @NotBlank String customerId,
        @NotBlank String customerName,
        @NotBlank String item,
        @Min(1) @Max(100) int quantity,
        @NotNull @DecimalMin("0.01") BigDecimal price,
        @NotBlank String city) {
}
