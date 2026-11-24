package com.pedidos360.analytics.listener;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.analytics.model.FraudAlertEventDTO;
import com.pedidos360.analytics.model.InteractionEventDTO;
import com.pedidos360.analytics.service.AnalyticsProcessorService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class AnalyticsKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsKafkaListener.class);

    private final AnalyticsProcessorService processorService;
    private final ObjectMapper objectMapper;

    public AnalyticsKafkaListener(AnalyticsProcessorService processorService, ObjectMapper objectMapper) {
        this.processorService = processorService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "${pedidos360.kafka.topics.interactions:interacciones-user}",
            groupId = "recommendation-consumer-group"
    )
    public void onUserInteraction(
            @Payload Map<String, Object> payload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key) {
        InteractionEventDTO dto = objectMapper.convertValue(payload, InteractionEventDTO.class);
        log.debug("Kafka interaction received topic={} partition={} offset={} key={} action={}",
                topic, partition, offset, key, dto != null ? dto.action() : null);
        processorService.processInteraction(dto, topic, partition, offset, key);
    }

    @KafkaListener(
            topics = "${pedidos360.kafka.topics.fraud-alerts:fraud-alerts}",
            groupId = "analytics-fraud-group"
    )
    public void onFraudAlert(
            @Payload Map<String, Object> payload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key) {
        FraudAlertEventDTO dto = objectMapper.convertValue(payload, FraudAlertEventDTO.class);
        log.warn("Kafka fraud alert received topic={} partition={} offset={} client={}",
                topic, partition, offset, dto != null ? dto.clientId() : null);
        processorService.processFraudAlert(dto, topic, partition, offset, key);
    }
}
