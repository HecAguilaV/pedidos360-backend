package com.pedidos360.listener;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.event.IntentoPagoEvent;
import com.pedidos360.service.AntifraudVelocityService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class PaymentVelocityKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentVelocityKafkaListener.class);

    private final AntifraudVelocityService antifraudService;
    private final ObjectMapper objectMapper;

    public PaymentVelocityKafkaListener(AntifraudVelocityService antifraudService, ObjectMapper objectMapper) {
        this.antifraudService = antifraudService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "${pedidos360.kafka.topics.payment-attempts:payment-attempts}",
            groupId = "payment-velocity-group"
    )
    public void onPaymentAttempt(
            @Payload Map<String, Object> payload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key) {
        IntentoPagoEvent event = objectMapper.convertValue(payload, IntentoPagoEvent.class);
        log.debug("[KAFKA VELOCITY] topic={} partition={} offset={} key={} client={}",
                topic, partition, offset, key, event != null ? event.clientId() : null);
        antifraudService.evaluateFromKafka(event);
    }
}
