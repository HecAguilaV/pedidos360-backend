package com.pedidos360.event;

import java.math.BigDecimal;

public record IntentoPagoEvent(
        String eventId,
        String entityKey,
        String clientId,
        String cardMasked,
        Long orderId,
        BigDecimal amount,
        String source,
        Long timestamp
) {
}
