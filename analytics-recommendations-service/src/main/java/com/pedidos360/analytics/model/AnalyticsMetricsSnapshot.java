package com.pedidos360.analytics.model;

import java.util.List;

public record AnalyticsMetricsSnapshot(
        long totalEvents,
        long totalViews,
        long totalCartAdds,
        long totalPurchases,
        long totalFraudAlerts,
        boolean dynamoDbConnected,
        List<TopProductMetric> topProducts,
        List<FraudAlertEventDTO> recentFraudAlerts,
        List<StreamTelemetryEvent> recentEvents,
        long timestamp
) {
    public record TopProductMetric(String itemId, String itemName, String category, long interactions, double score) {
    }

    public record StreamTelemetryEvent(
            String topic,
            int partition,
            long offset,
            String key,
            String action,
            String itemId,
            long timestamp
    ) {
    }
}
