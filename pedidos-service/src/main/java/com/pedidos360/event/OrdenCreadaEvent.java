package com.pedidos360.event;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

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

    public OrdenCreadaEvent(
            Long orderId,
            String cliente,
            String clienteEmail,
            BigDecimal total,
            String estado,
            List<ItemOrdenEvent> items,
            LocalDateTime fecha) {
        this(orderId, cliente, clienteEmail, total, estado, items, fecha, null, null);
    }

    public record ItemOrdenEvent(
        String productCode,
        String productName,
        Integer quantity,
        BigDecimal unitPrice
    ) implements Serializable {}
}
