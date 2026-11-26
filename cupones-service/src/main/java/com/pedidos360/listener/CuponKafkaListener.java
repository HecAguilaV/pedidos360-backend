package com.pedidos360.listener;

import com.pedidos360.service.CuponesService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class CuponKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(CuponKafkaListener.class);

    private final CuponesService cuponesService;

    public CuponKafkaListener(CuponesService cuponesService) {
        this.cuponesService = cuponesService;
    }

    @KafkaListener(
            topics = "${pedidos360.kafka.topics.fraud-alerts:fraud-alerts}",
            groupId = "${pedidos360.kafka.groups.fraud:cupones-fraud-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onFraudAlert(
            @Payload(required = false) Map<String, Object> payload,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key) {
        if (payload == null) {
            throw new IllegalArgumentException("Payload nulo en fraud-alerts para cupones-fraud-group");
        }
        String entityKey = firstNonBlank(
                stringValue(payload.get("clientId")),
                stringValue(payload.get("entityKey")),
                key
        );
        String reason = firstNonBlank(
                stringValue(payload.get("reason")),
                stringValue(payload.get("motivo")),
                "Bloqueo preventivo por alerta antifraude"
        );
        log.warn("Alerta de fraude recibida en cupones-fraud-group para entityKey={}", entityKey);
        cuponesService.registrarBloqueoFraude(entityKey, reason);
    }

    @KafkaListener(
            topics = "${pedidos360.kafka.topics.interactions:interacciones-user}",
            groupId = "${pedidos360.kafka.groups.retention:cupones-retention-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onUserInteraction(@Payload(required = false) Map<String, Object> payload) {
        if (payload == null) {
            throw new IllegalArgumentException("Payload nulo en interacciones-user para cupones-retention-group");
        }
        String clientId = stringValue(payload.get("clientId"));
        String action = stringValue(payload.get("action"));
        cuponesService.registrarInteraccionStream(clientId, action);
    }

    private static String stringValue(Object raw) {
        return raw != null ? String.valueOf(raw).trim() : null;
    }

    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank() && !"null".equalsIgnoreCase(v)) {
                return v;
            }
        }
        return null;
    }
}
