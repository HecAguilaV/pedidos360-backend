package com.pedidos360.analytics.controller;

import com.pedidos360.analytics.model.AnalyticsMetricsSnapshot;
import com.pedidos360.analytics.model.InteractionEventDTO;
import com.pedidos360.analytics.model.RecomendacionEntity;
import com.pedidos360.analytics.service.AnalyticsProcessorService;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

@RestController
@RequestMapping("/api/v1/analytics")
public class AnalyticsController {

    private static final String[][] SEED_PRODUCTS = {
            {"PROD-001", "Laptop Dell Latitude 5440", "Computadores"},
            {"PROD-002", "Mouse Logitech MX Master 3S", "Perifericos"},
            {"PROD-003", "Monitor LG UltraWide 29", "Monitores"},
            {"PROD-004", "Teclado Mecanico Keychron K2", "Perifericos"},
            {"PROD-005", "Docking Station USB-C Dell", "Accesorios"}
    };

    private static final String[] ACTIONS = {"view", "view", "cart", "purchase"};

    private final AnalyticsProcessorService processorService;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${pedidos360.kafka.topics.interactions:interacciones-user}")
    private String interactionsTopic;

    public AnalyticsController(
            AnalyticsProcessorService processorService,
            KafkaTemplate<String, Object> kafkaTemplate) {
        this.processorService = processorService;
        this.kafkaTemplate = kafkaTemplate;
    }

    @GetMapping("/recomendaciones")
    public ResponseEntity<List<RecomendacionEntity>> getRecomendaciones(
            @RequestParam(name = "userId", required = false, defaultValue = "global") String userId) {
        return ResponseEntity.ok(processorService.getRecommendationsForUser(userId));
    }

    @GetMapping("/metrics")
    public ResponseEntity<AnalyticsMetricsSnapshot> getMetrics() {
        return ResponseEntity.ok(processorService.buildSnapshot());
    }

    @PostMapping("/interacciones")
    public ResponseEntity<Map<String, Object>> publishInteraction(@Valid @RequestBody InteractionEventDTO event) {
        long ts = event.timestamp() != null ? event.timestamp() : System.currentTimeMillis();
        InteractionEventDTO enriched = new InteractionEventDTO(
                event.clientId(),
                event.itemId(),
                event.itemName(),
                event.category(),
                event.action(),
                event.weight(),
                ts
        );
        kafkaTemplate.send(interactionsTopic, enriched.clientId(), enriched);
        return ResponseEntity.accepted().body(Map.of(
                "status", "PUBLISHED",
                "topic", interactionsTopic,
                "key", enriched.clientId(),
                "itemId", enriched.itemId(),
                "action", enriched.action()
        ));
    }

    @PostMapping("/load-test")
    public ResponseEntity<Map<String, Object>> runLoadTest(
            @RequestParam(name = "count", defaultValue = "100") int count) {
        int clamped = Math.max(1, Math.min(count, 2000));
        long startedAt = System.currentTimeMillis();
        ThreadLocalRandom random = ThreadLocalRandom.current();

        for (int index = 0; index < clamped; index++) {
            String[] chosen = SEED_PRODUCTS[random.nextInt(SEED_PRODUCTS.length)];
            String userKey = "load-user-" + ((index % 8) + 1);
            String action = ACTIONS[random.nextInt(ACTIONS.length)];
            InteractionEventDTO dto = new InteractionEventDTO(
                    userKey,
                    chosen[0],
                    chosen[1],
                    chosen[2],
                    action,
                    null,
                    System.currentTimeMillis()
            );
            kafkaTemplate.send(interactionsTopic, userKey, dto);
        }

        long elapsedMs = System.currentTimeMillis() - startedAt;
        return ResponseEntity.accepted().body(Map.of(
                "status", "LOAD_TEST_DISPATCHED",
                "eventsPublished", clamped,
                "topic", interactionsTopic,
                "dispatchTimeMs", elapsedMs
        ));
    }
}
