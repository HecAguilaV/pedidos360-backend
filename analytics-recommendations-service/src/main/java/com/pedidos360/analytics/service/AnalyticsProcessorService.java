package com.pedidos360.analytics.service;

import com.pedidos360.analytics.model.AlertaFraudeEntity;
import com.pedidos360.analytics.model.AnalyticsMetricsSnapshot;
import com.pedidos360.analytics.model.AnalyticsMetricsSnapshot.StreamTelemetryEvent;
import com.pedidos360.analytics.model.AnalyticsMetricsSnapshot.TopProductMetric;
import com.pedidos360.analytics.model.FraudAlertEventDTO;
import com.pedidos360.analytics.model.InteraccionEntity;
import com.pedidos360.analytics.model.InteractionEventDTO;
import com.pedidos360.analytics.model.RecomendacionEntity;
import com.pedidos360.analytics.websocket.AnalyticsWebSocketHandler;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class AnalyticsProcessorService {

    private static final int MAX_RECENT_ITEMS = 15;
    private static final int TOP_LIMIT = 3;
    private static final Comparator<ProductAccumulator> RECOMMENDATION_ORDER =
            Comparator.comparingLong(ProductAccumulator::lastTimestamp).reversed()
                    .thenComparing(Comparator.comparingLong(ProductAccumulator::interactions).reversed())
                    .thenComparing(ProductAccumulator::itemId);

    private final DynamoDbAnalyticsStore dynamoStore;
    private final AnalyticsWebSocketHandler webSocketHandler;

    private final AtomicLong totalEvents = new AtomicLong(0);
    private final AtomicLong totalViews = new AtomicLong(0);
    private final AtomicLong totalCartAdds = new AtomicLong(0);
    private final AtomicLong totalPurchases = new AtomicLong(0);
    private final AtomicLong totalFraudAlerts = new AtomicLong(0);

    private final Set<String> processedMessageKeys = ConcurrentHashMap.newKeySet();
    private final Map<String, List<InteraccionEntity>> userInteractionsCache = new ConcurrentHashMap<>();
    private final Map<String, List<RecomendacionEntity>> userRecommendationsCache = new ConcurrentHashMap<>();
    private final Map<String, ProductAccumulator> globalProductScores = new ConcurrentHashMap<>();
    private final Deque<FraudAlertEventDTO> recentFraudAlerts = new ConcurrentLinkedDeque<>();
    private final Deque<StreamTelemetryEvent> recentTelemetry = new ConcurrentLinkedDeque<>();

    public AnalyticsProcessorService(
            DynamoDbAnalyticsStore dynamoStore,
            AnalyticsWebSocketHandler webSocketHandler) {
        this.dynamoStore = dynamoStore;
        this.webSocketHandler = webSocketHandler;
    }

    @PostConstruct
    void bindSnapshotSupplier() {
        webSocketHandler.setSnapshotSupplier(this::buildSnapshot);
    }

    public void processInteraction(InteractionEventDTO event, String topic, int partition, long offset, String key) {
        if (event == null || isBlank(event.clientId()) || isBlank(event.itemId()) || isBlank(event.action())) {
            throw new IllegalArgumentException("Evento de interaccion invalido: clientId, itemId y action son requeridos");
        }

        String dedupKey = topic + ":" + partition + ":" + offset;
        if (offset >= 0 && !processedMessageKeys.add(dedupKey)) {
            return;
        }
        if (processedMessageKeys.size() > 20_000) {
            processedMessageKeys.clear();
        }

        long now = event.timestamp() != null ? event.timestamp() : System.currentTimeMillis();
        String normalizedClient = event.clientId().trim();
        String normalizedAction = event.action().trim().toLowerCase();
        double weight = event.weight() != null && event.weight() > 0 ? event.weight() : resolveWeight(normalizedAction);

        InteraccionEntity entity = new InteraccionEntity();
        entity.setClientId(normalizedClient);
        entity.setTimestamp(now);
        entity.setItemId(event.itemId().trim());
        entity.setItemName(!isBlank(event.itemName()) ? event.itemName().trim() : event.itemId().trim());
        entity.setCategory(!isBlank(event.category()) ? event.category().trim() : "Hardware");
        entity.setAction(normalizedAction);
        entity.setWeight(weight);

        dynamoStore.saveInteraction(entity);
        userInteractionsCache.computeIfAbsent(entity.getClientId(), k -> new CopyOnWriteArrayList<>()).add(entity);

        totalEvents.incrementAndGet();
        switch (normalizedAction) {
            case "purchase", "compra" -> totalPurchases.incrementAndGet();
            case "cart", "carrito" -> totalCartAdds.incrementAndGet();
            default -> totalViews.incrementAndGet();
        }

        if (isRecommendationEligible(entity.getClientId(), entity.getItemId(), entity.getCategory(), normalizedAction)) {
            globalProductScores.compute(entity.getItemId(), (id, existing) -> {
                if (existing == null) {
                    return new ProductAccumulator(id, entity.getItemName(), entity.getCategory(), 1L, weight, now);
                }
                return new ProductAccumulator(
                        id,
                        !isBlank(entity.getItemName()) ? entity.getItemName() : existing.itemName,
                        !isBlank(entity.getCategory()) ? entity.getCategory() : existing.category,
                        existing.interactions + 1L,
                        existing.score + weight,
                        Math.max(existing.lastTimestamp, now)
                );
            });

            recomputeRecommendations(entity.getClientId(), now);
        }

        pushRecentTelemetry(new StreamTelemetryEvent(
                topic,
                partition,
                offset,
                key != null ? key : entity.getClientId(),
                normalizedAction,
                entity.getItemId(),
                now
        ));

        webSocketHandler.broadcast(buildSnapshot());
    }

    public void processFraudAlert(FraudAlertEventDTO alert, String topic, int partition, long offset, String key) {
        if (alert == null || isBlank(alert.clientId())) {
            throw new IllegalArgumentException("Alerta antifraude invalida: clientId es requerido");
        }

        long now = alert.timestamp() != null ? alert.timestamp() : System.currentTimeMillis();
        AlertaFraudeEntity entity = new AlertaFraudeEntity();
        entity.setClientId(alert.clientId().trim());
        entity.setTimestamp(now);
        entity.setCardMasked(alert.cardMasked() != null ? alert.cardMasked() : "****");
        entity.setAttemptCount(alert.attemptCount() != null ? alert.attemptCount() : 0);
        entity.setWindowSeconds(alert.windowSeconds() != null ? alert.windowSeconds() : 10L);
        entity.setReason(alert.reason() != null ? alert.reason() : "Regla de velocidad >3 intentos en 10s");

        dynamoStore.saveFraudAlert(entity);
        totalFraudAlerts.incrementAndGet();

        recentFraudAlerts.addFirst(new FraudAlertEventDTO(
                entity.getClientId(),
                entity.getCardMasked(),
                entity.getAttemptCount(),
                entity.getWindowSeconds(),
                entity.getReason(),
                now
        ));
        while (recentFraudAlerts.size() > MAX_RECENT_ITEMS) {
            recentFraudAlerts.pollLast();
        }

        pushRecentTelemetry(new StreamTelemetryEvent(
                topic,
                partition,
                offset,
                key != null ? key : entity.getClientId(),
                "fraud_alert",
                entity.getCardMasked(),
                now
        ));

        webSocketHandler.broadcast(buildSnapshot());
    }

    public List<RecomendacionEntity> getRecommendationsForUser(String userId) {
        if (!isBlank(userId)) {
            List<RecomendacionEntity> cached = userRecommendationsCache.get(userId.trim());
            if (cached != null && !cached.isEmpty()) {
                return filterValidRecommendations(cached);
            }
            List<RecomendacionEntity> fromDynamo = dynamoStore.findRecommendationsByClient(userId.trim());
            if (!fromDynamo.isEmpty()) {
                List<RecomendacionEntity> filtered = filterValidRecommendations(fromDynamo);
                if (!filtered.isEmpty()) {
                    userRecommendationsCache.put(userId.trim(), filtered);
                    return filtered;
                }
            }
        }
        return buildGlobalFallbackRecommendations();
    }

    public AnalyticsMetricsSnapshot buildSnapshot() {
        List<TopProductMetric> topProducts = globalProductScores.values().stream()
                .sorted(RECOMMENDATION_ORDER)
                .limit(TOP_LIMIT)
                .map(acc -> new TopProductMetric(acc.itemId, acc.itemName, acc.category, acc.interactions, acc.score))
                .toList();

        return new AnalyticsMetricsSnapshot(
                totalEvents.get(),
                totalViews.get(),
                totalCartAdds.get(),
                totalPurchases.get(),
                totalFraudAlerts.get(),
                dynamoStore.isConnected(),
                topProducts,
                new ArrayList<>(recentFraudAlerts),
                new ArrayList<>(recentTelemetry),
                System.currentTimeMillis()
        );
    }

    private void recomputeRecommendations(String clientId, long updatedAt) {
        List<InteraccionEntity> history = dynamoStore.findInteractionsByClient(clientId);
        if (history.isEmpty()) {
            history = userInteractionsCache.getOrDefault(clientId, List.of());
        }

        Map<String, ProductAccumulator> userScores = new HashMap<>();

        for (InteraccionEntity item : history) {
            if (!isProductRecordEligible(item.getItemId(), item.getCategory(), item.getAction())) {
                continue;
            }
            double w = item.getWeight() != null ? item.getWeight() : 1.0;
            long itemTs = item.getTimestamp() != null ? item.getTimestamp() : 0L;
            userScores.compute(item.getItemId(), (id, existing) -> {
                if (existing == null) {
                    return new ProductAccumulator(id, item.getItemName(), item.getCategory(), 1L, w, itemTs);
                }
                return new ProductAccumulator(
                        id,
                        item.getItemName(),
                        item.getCategory(),
                        existing.interactions + 1L,
                        existing.score + w,
                        Math.max(existing.lastTimestamp, itemTs)
                );
            });
        }

        // Merge recent storewide interactions so the latest activity rises immediately
        for (ProductAccumulator globalItem : globalProductScores.values()) {
            userScores.merge(globalItem.itemId(), globalItem, (existing, global) ->
                    new ProductAccumulator(
                            existing.itemId(),
                            global.lastTimestamp() >= existing.lastTimestamp() ? global.itemName() : existing.itemName(),
                            global.lastTimestamp() >= existing.lastTimestamp() ? global.category() : existing.category(),
                            Math.max(existing.interactions(), global.interactions()),
                            Math.max(existing.score(), global.score()),
                            Math.max(existing.lastTimestamp(), global.lastTimestamp())
                    ));
        }

        List<ProductAccumulator> ranked = userScores.values().stream()
                .sorted(RECOMMENDATION_ORDER)
                .limit(TOP_LIMIT)
                .toList();

        List<RecomendacionEntity> entities = new ArrayList<>();
        for (int i = 0; i < ranked.size(); i++) {
            ProductAccumulator acc = ranked.get(i);
            RecomendacionEntity rec = new RecomendacionEntity();
            rec.setClientId(clientId);
            rec.setRankPosition(i + 1);
            rec.setItemId(acc.itemId);
            rec.setItemName(acc.itemName);
            rec.setCategory(acc.category);
            rec.setScore(Math.round(acc.score * 100.0) / 100.0);
            rec.setInteractions(acc.interactions);
            rec.setUpdatedAt(updatedAt);
            entities.add(rec);
        }

        userRecommendationsCache.put(clientId, entities);
        dynamoStore.replaceRecommendations(clientId, entities);
    }

    private List<RecomendacionEntity> buildGlobalFallbackRecommendations() {
        List<ProductAccumulator> ranked = globalProductScores.values().stream()
                .sorted(RECOMMENDATION_ORDER)
                .limit(TOP_LIMIT)
                .toList();
        List<RecomendacionEntity> result = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (int i = 0; i < ranked.size(); i++) {
            ProductAccumulator acc = ranked.get(i);
            RecomendacionEntity rec = new RecomendacionEntity();
            rec.setClientId("global");
            rec.setRankPosition(i + 1);
            rec.setItemId(acc.itemId);
            rec.setItemName(acc.itemName);
            rec.setCategory(acc.category);
            rec.setScore(Math.round(acc.score * 100.0) / 100.0);
            rec.setInteractions(acc.interactions);
            rec.setUpdatedAt(now);
            result.add(rec);
        }
        return result;
    }

    private List<RecomendacionEntity> filterValidRecommendations(List<RecomendacionEntity> source) {
        return source.stream()
                .filter(rec -> isProductRecordEligible(rec.getItemId(), rec.getCategory(), null))
                .limit(TOP_LIMIT)
                .toList();
    }

    static boolean isRecommendationEligible(String clientId, String itemId, String category, String action) {
        if (!isBlank(clientId) && clientId.trim().toLowerCase().startsWith("load-user-")) {
            return false;
        }
        return isProductRecordEligible(itemId, category, action);
    }

    static boolean isProductRecordEligible(String itemId, String category, String action) {
        if (!isBlank(action) && action.trim().equalsIgnoreCase("coupon_apply")) {
            return false;
        }
        if (!isBlank(itemId) && itemId.trim().toUpperCase().startsWith("COUPON-")) {
            return false;
        }
        if (!isBlank(category)) {
            String catLower = category.trim().toLowerCase();
            if ("promociones".equals(catLower) || "cupones".equals(catLower)) {
                return false;
            }
        }
        return true;
    }

    private void pushRecentTelemetry(StreamTelemetryEvent telemetry) {
        recentTelemetry.addFirst(telemetry);
        while (recentTelemetry.size() > MAX_RECENT_ITEMS) {
            recentTelemetry.pollLast();
        }
    }

    static double resolveWeight(String action) {
        return switch (action) {
            case "purchase", "compra" -> 3.0;
            case "cart", "carrito" -> 2.0;
            default -> 1.0;
        };
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private record ProductAccumulator(
            String itemId,
            String itemName,
            String category,
            long interactions,
            double score,
            long lastTimestamp) {
    }
}
