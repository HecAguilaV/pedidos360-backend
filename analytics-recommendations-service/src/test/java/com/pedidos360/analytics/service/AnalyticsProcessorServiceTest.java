package com.pedidos360.analytics.service;

import com.pedidos360.analytics.model.AlertaFraudeEntity;
import com.pedidos360.analytics.model.AnalyticsMetricsSnapshot;
import com.pedidos360.analytics.model.FraudAlertEventDTO;
import com.pedidos360.analytics.model.InteraccionEntity;
import com.pedidos360.analytics.model.InteractionEventDTO;
import com.pedidos360.analytics.model.RecomendacionEntity;
import com.pedidos360.analytics.websocket.AnalyticsWebSocketHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AnalyticsProcessorServiceTest {

    @Mock
    private DynamoDbAnalyticsStore dynamoStore;

    @Mock
    private AnalyticsWebSocketHandler webSocketHandler;

    private AnalyticsProcessorService service;

    @BeforeEach
    void setUp() {
        service = new AnalyticsProcessorService(dynamoStore, webSocketHandler);
    }

    @Test
    void shouldRankTop5RecommendationsByWeightedActionsAndPersistToDynamoDb() {
        when(dynamoStore.findInteractionsByClient("client-1")).thenReturn(List.of());
        when(dynamoStore.isConnected()).thenReturn(true);

        service.processInteraction(
                new InteractionEventDTO("client-1", "PROD-001", "Laptop Dell", "Computadores", "view", null, 1000L),
                "interacciones-user", 0, 1L, "client-1"
        );
        service.processInteraction(
                new InteractionEventDTO("client-1", "PROD-002", "Mouse MX", "Perifericos", "cart", null, 1001L),
                "interacciones-user", 0, 2L, "client-1"
        );
        service.processInteraction(
                new InteractionEventDTO("client-1", "PROD-003", "Monitor LG", "Monitores", "purchase", null, 1002L),
                "interacciones-user", 0, 3L, "client-1"
        );

        List<RecomendacionEntity> recs = service.getRecommendationsForUser("client-1");
        assertThat(recs).hasSize(3);
        assertThat(recs.get(0).getItemId()).isEqualTo("PROD-003");
        assertThat(recs.get(0).getScore()).isEqualTo(3.0);
        assertThat(recs.get(0).getRankPosition()).isEqualTo(1);
        assertThat(recs.get(1).getItemId()).isEqualTo("PROD-002");
        assertThat(recs.get(1).getScore()).isEqualTo(2.0);
        assertThat(recs.get(2).getItemId()).isEqualTo("PROD-001");
        assertThat(recs.get(2).getScore()).isEqualTo(1.0);

        verify(dynamoStore, times(3)).saveInteraction(any(InteraccionEntity.class));
        verify(dynamoStore, times(3)).replaceRecommendations(eq("client-1"), anyList());
        verify(webSocketHandler, times(3)).broadcast(any(AnalyticsMetricsSnapshot.class));

        AnalyticsMetricsSnapshot snapshot = service.buildSnapshot();
        assertThat(snapshot.totalEvents()).isEqualTo(3);
        assertThat(snapshot.totalViews()).isEqualTo(1);
        assertThat(snapshot.totalCartAdds()).isEqualTo(1);
        assertThat(snapshot.totalPurchases()).isEqualTo(1);
        assertThat(snapshot.dynamoDbConnected()).isTrue();
    }

    @Test
    void shouldDeduplicateRepeatedTopicPartitionOffsetEvents() {
        when(dynamoStore.findInteractionsByClient("client-1")).thenReturn(List.of());

        InteractionEventDTO dto = new InteractionEventDTO("client-1", "PROD-001", "Laptop", "Computadores", "view", null, 2000L);
        service.processInteraction(dto, "interacciones-user", 1, 42L, "client-1");
        service.processInteraction(dto, "interacciones-user", 1, 42L, "client-1");

        verify(dynamoStore, times(1)).saveInteraction(any(InteraccionEntity.class));
        assertThat(service.buildSnapshot().totalEvents()).isEqualTo(1);
    }

    @Test
    void shouldRejectInvalidInteractionEventForDltRouting() {
        InteractionEventDTO invalid = new InteractionEventDTO("", "PROD-001", "Laptop", "Computadores", "view", null, 3000L);

        assertThatThrownBy(() -> service.processInteraction(invalid, "interacciones-user", 0, 5L, ""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("clientId");

        verify(dynamoStore, never()).saveInteraction(any());
        verify(webSocketHandler, never()).broadcast(any());
    }

    @Test
    void shouldPersistFraudAlertAndBroadcastLiveSnapshot() {
        FraudAlertEventDTO alert = new FraudAlertEventDTO(
                "client-fraud", "4051 **** **** 6623", 4, 10L, "Velocidad > 3 intentos en 10s", 5000L
        );

        service.processFraudAlert(alert, "fraud-alerts", 0, 10L, "client-fraud");

        ArgumentCaptor<AlertaFraudeEntity> captor = ArgumentCaptor.forClass(AlertaFraudeEntity.class);
        verify(dynamoStore, times(1)).saveFraudAlert(captor.capture());
        assertThat(captor.getValue().getClientId()).isEqualTo("client-fraud");
        assertThat(captor.getValue().getAttemptCount()).isEqualTo(4);

        AnalyticsMetricsSnapshot snapshot = service.buildSnapshot();
        assertThat(snapshot.totalFraudAlerts()).isEqualTo(1);
        assertThat(snapshot.recentFraudAlerts()).hasSize(1);
        assertThat(snapshot.recentEvents()).hasSize(1);
        assertThat(snapshot.recentEvents().get(0).action()).isEqualTo("fraud_alert");
        verify(webSocketHandler, times(1)).broadcast(any(AnalyticsMetricsSnapshot.class));
    }
}
