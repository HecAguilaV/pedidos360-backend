package com.pedidos360.event;

public record FraudAlertEvent(
        String clientId,
        String cardMasked,
        Integer attemptCount,
        Long windowSeconds,
        String reason,
        Long timestamp
) {
}
