package com.pedidos360.analytics.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.analytics.model.AnalyticsMetricsSnapshot;
import com.pedidos360.analytics.model.RecomendacionEntity;
import com.pedidos360.analytics.service.AnalyticsProcessorService;
import com.pedidos360.analytics.service.KafkaAdminService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class AnalyticsAndKafkaAdminControllerTest {

    @Mock
    private AnalyticsProcessorService processorService;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Mock
    private KafkaAdminService kafkaAdminService;

    private MockMvc mockMvc;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        AnalyticsController analyticsController = new AnalyticsController(processorService, kafkaTemplate);
        ReflectionTestUtils.setField(analyticsController, "interactionsTopic", "interacciones-user");
        KafkaAdminController kafkaAdminController = new KafkaAdminController(kafkaAdminService);
        mockMvc = MockMvcBuilders.standaloneSetup(analyticsController, kafkaAdminController).build();
    }

    @Test
    void shouldPublishValidInteractionEventAndRejectBlankClientId() throws Exception {
        String validPayload = objectMapper.writeValueAsString(Map.of(
                "clientId", "user-1",
                "itemId", "PROD-001",
                "itemName", "Laptop Dell",
                "category", "Computadores",
                "action", "view"
        ));

        mockMvc.perform(post("/api/v1/analytics/interacciones")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validPayload))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("PUBLISHED"))
                .andExpect(jsonPath("$.topic").value("interacciones-user"))
                .andExpect(jsonPath("$.key").value("user-1"));

        verify(kafkaTemplate, times(1)).send(eq("interacciones-user"), eq("user-1"), any());

        String invalidPayload = objectMapper.writeValueAsString(Map.of(
                "clientId", "",
                "itemId", "PROD-001",
                "action", "view"
        ));
        mockMvc.perform(post("/api/v1/analytics/interacciones")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidPayload))
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldReturnRecommendationsMetricsAndRunLoadTest() throws Exception {
        RecomendacionEntity rec = new RecomendacionEntity();
        rec.setClientId("user-1");
        rec.setRankPosition(1);
        rec.setItemId("PROD-002");
        rec.setScore(3.0);
        when(processorService.getRecommendationsForUser("user-1")).thenReturn(List.of(rec));

        AnalyticsMetricsSnapshot snapshot = new AnalyticsMetricsSnapshot(
                5, 3, 1, 1, 0, true, List.of(), List.of(), List.of(), 123456L
        );
        when(processorService.buildSnapshot()).thenReturn(snapshot);

        mockMvc.perform(get("/api/v1/analytics/recomendaciones").param("userId", "user-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].itemId").value("PROD-002"));

        mockMvc.perform(get("/api/v1/analytics/metrics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalEvents").value(5))
                .andExpect(jsonPath("$.dynamoDbConnected").value(true));

        mockMvc.perform(post("/api/v1/analytics/load-test").param("count", "10"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventsPublished").value(10));

        verify(kafkaTemplate, times(10)).send(eq("interacciones-user"), any(), any());
    }

    @Test
    void shouldManageKafkaTopicsAndConsumerGroupsViaAdminController() throws Exception {
        when(kafkaAdminService.listTopics()).thenReturn(List.of(
                Map.of("name", "interacciones-user", "partitions", 3, "replicationFactor", 1)
        ));
        when(kafkaAdminService.listConsumerGroups()).thenReturn(List.of(
                Map.of("groupId", "recommendation-consumer-group", "state", "STABLE", "totalLag", 0L)
        ));

        mockMvc.perform(get("/api/v1/kafka/admin/topics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("interacciones-user"))
                .andExpect(jsonPath("$[0].partitions").value(3));

        mockMvc.perform(post("/api/v1/kafka/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"demo-topic\",\"partitions\":3,\"replicationFactor\":1,\"retentionMs\":\"600000\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CREATED"));
        verify(kafkaAdminService).createTopic("demo-topic", 3, (short) 1, "600000");

        mockMvc.perform(put("/api/v1/kafka/admin/topics/demo-topic")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"partitions\":6,\"retentionMs\":\"300000\",\"cleanupPolicy\":\"delete\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UPDATED"));
        verify(kafkaAdminService).updateTopicConfig("demo-topic", 6, "300000", "delete");

        mockMvc.perform(delete("/api/v1/kafka/admin/topics/__consumer_offsets"))
                .andExpect(status().isBadRequest());

        mockMvc.perform(delete("/api/v1/kafka/admin/topics/demo-topic"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DELETED"));
        verify(kafkaAdminService).deleteTopic("demo-topic");

        mockMvc.perform(get("/api/v1/kafka/admin/consumer-groups"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].groupId").value("recommendation-consumer-group"));
    }

    @Test
    void shouldHandleNullMessageTimeoutAndInvalidUpdatePartitionsSafely() throws Exception {
        when(kafkaAdminService.listTopics()).thenThrow(new java.util.concurrent.TimeoutException());

        mockMvc.perform(get("/api/v1/kafka/admin/topics"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.details").value("TimeoutException"));

        mockMvc.perform(put("/api/v1/kafka/admin/topics/demo-topic")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"partitions\":0}"))
                .andExpect(status().isBadRequest());
    }
}
