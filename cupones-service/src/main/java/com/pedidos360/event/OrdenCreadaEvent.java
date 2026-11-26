package com.pedidos360.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record OrdenCreadaEvent(
        Long orderId,
        String cliente,
        String clienteEmail,
        BigDecimal total,
        String estado,
        List<ItemOrdenEvent> items,
        LocalDateTime fecha,
        String codigoCupon,
        BigDecimal descuento
) implements Serializable {

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record ItemOrdenEvent(
            String productCode,
            String productName,
            Integer quantity,
            BigDecimal unitPrice
    ) implements Serializable {}
}
