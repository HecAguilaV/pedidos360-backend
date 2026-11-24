package com.pedidos360.analytics.model;

import jakarta.validation.constraints.NotBlank;

public record FraudAlertEventDTO(
        @NotBlank(message = "clientId es obligatorio") String clientId,
        String cardMasked,
        Integer attemptCount,
        Long windowSeconds,
        String reason,
        Long timestamp
) {
}
