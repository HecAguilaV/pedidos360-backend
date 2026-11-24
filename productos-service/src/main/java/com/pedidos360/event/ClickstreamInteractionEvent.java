package com.pedidos360.event;

public record ClickstreamInteractionEvent(
        String clientId,
        String itemId,
        String itemName,
        String category,
        String action,
        Double weight,
        Long timestamp
) {
}
