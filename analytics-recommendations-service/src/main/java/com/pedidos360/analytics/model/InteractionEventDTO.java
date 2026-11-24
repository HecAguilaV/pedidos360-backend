package com.pedidos360.analytics.model;

import jakarta.validation.constraints.NotBlank;

public record InteractionEventDTO(
        @NotBlank(message = "clientId es obligatorio") String clientId,
        @NotBlank(message = "itemId es obligatorio") String itemId,
        String itemName,
        String category,
        @NotBlank(message = "action es obligatorio") String action,
        Double weight,
        Long timestamp
) {
}
