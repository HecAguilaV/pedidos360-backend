package com.pedidos360.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.analytics.model.InteractionEventDTO;
import com.pedidos360.analytics.model.RecomendacionEntity;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "aws.dynamodb.endpoint=http://127.0.0.1:19999",
                "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
        }
)
@EmbeddedKafka(
        partitions = 3,
        topics = {
                "interacciones-user",
                "interacciones-user.DLT",
                "fraud-alerts",
                "fraud-alerts.DLT",
                "payment-attempts",
                "payment-attempts.DLT"
        }
)
@ActiveProfiles("dev")
@DirtiesContext
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AnalyticsEndToEndIntegrationTest {

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    @Order(1)
    void shouldProcessClickstreamOverRealKafkaComputeWeightedTop5AndPushLiveWebSocketFrames() throws Exception {
        BlockingQueue<String> wsFrames = new LinkedBlockingQueue<>();
        StandardWebSocketClient wsClient = new StandardWebSocketClient();
        WebSocketSession wsSession = wsClient.execute(new TextWebSocketHandler() {
            @Override
            protected void handleTextMessage(WebSocketSession session, TextMessage message) {
                wsFrames.offer(message.getPayload());
            }
        }, null, URI.create("ws://localhost:" + port + "/ws/analytics")).get(10, TimeUnit.SECONDS);

        try {
            // 1. Initial handshake snapshot must arrive immediately on connect
            String initialFrame = wsFrames.poll(5, TimeUnit.SECONDS);
            assertThat(initialFrame).isNotBlank();
            long baselineEvents = objectMapper.readTree(initialFrame).get("totalEvents").asLong();

            // 2. Global user views PROD-004 in category "Monitores" (wait until consumed on its partition before user sequence)
            String peerUser = "peer-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";
            postInteraction(new InteractionEventDTO(peerUser, "PROD-004", "Monitor Samsung Odyssey", "Monitores", "view", null, 1000L));
            awaitUserRecommendations(peerUser);

            // 3. Target user interacts with 3 distinct items (view=1, cart=2, purchase=3 in "Monitores")
            String userId = "ana-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";
            postInteraction(new InteractionEventDTO(userId, "PROD-001", "Laptop Dell", "Computadores", "view", null, 1001L));
            postInteraction(new InteractionEventDTO(userId, "PROD-002", "Mouse MX", "Perifericos", "cart", null, 1002L));
            postInteraction(new InteractionEventDTO(userId, "PROD-003", "Monitor LG UltraWide", "Monitores", "purchase", null, 1003L));

            // 4. Read live WebSocket broadcast frames until all 4 new events have been consumed from real Kafka
            JsonNode latestSnapshot = awaitSnapshotWithMinEvents(wsFrames, baselineEvents + 4L);
            assertThat(latestSnapshot.get("totalPurchases").asLong()).isGreaterThanOrEqualTo(1L);
            assertThat(latestSnapshot.get("totalCartAdds").asLong()).isGreaterThanOrEqualTo(1L);
            assertThat(latestSnapshot.get("totalViews").asLong()).isGreaterThanOrEqualTo(2L);
            assertThat(latestSnapshot.get("topProducts").size()).isGreaterThanOrEqualTo(3);
            assertThat(latestSnapshot.get("recentEvents").size()).isGreaterThanOrEqualTo(1);
            assertThat(latestSnapshot.get("recentEvents").get(0).get("offset").asLong()).isGreaterThanOrEqualTo(0L);

            // 5. Verify Top-3 recommendations ranked by interaction count (tie broken by weight: PROD-003=3.0 > PROD-002=2.0 > PROD-001=1.0)
            ResponseEntity<List<RecomendacionEntity>> recResp = restTemplate.exchange(
                    "/api/v1/analytics/recomendaciones?userId=" + userId,
                    HttpMethod.GET,
                    null,
                    new ParameterizedTypeReference<>() {}
            );
            assertThat(recResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            List<RecomendacionEntity> recs = recResp.getBody();
            assertThat(recs).isNotNull().hasSize(3);
            assertThat(recs.get(0).getItemId()).isEqualTo("PROD-003");
            assertThat(recs.get(0).getInteractions()).isEqualTo(1L);
            assertThat(recs.get(0).getScore()).isEqualTo(3.0);
            assertThat(recs.get(1).getItemId()).isEqualTo("PROD-002");
            assertThat(recs.get(1).getScore()).isEqualTo(2.0);
            assertThat(recs.get(2).getItemId()).isEqualTo("PROD-001");
            assertThat(recs.get(2).getScore()).isEqualTo(1.0);
        } finally {
            wsSession.close();
        }
    }

    @Test
    @Order(2)
    void shouldRouteCorruptBytesAndInvalidJsonToRealDltWithoutBlockingSubsequentMessages() throws Exception {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "dlt-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
        );
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, byte[]> dltConsumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new ByteArrayDeserializer()
        ).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(dltConsumer, "interacciones-user.DLT");

        Map<String, Object> rawProducerProps = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class
        );

        String survivorUser = "survivor-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";
        try (KafkaProducer<String, byte[]> rawProducer = new KafkaProducer<>(rawProducerProps)) {
            // 1. Corrupt non-JSON bytes on partition 0 (triggers ErrorHandlingDeserializer -> DLT)
            rawProducer.send(new ProducerRecord<>(
                    "interacciones-user", 0, "bad-key-1", "<<<CORRUPT_NON_JSON_BYTES>>>".getBytes(StandardCharsets.UTF_8)
            )).get(5, TimeUnit.SECONDS);

            // 2. Structurally valid JSON but missing required clientId on same partition 0 (triggers IllegalArgumentException -> DLT)
            rawProducer.send(new ProducerRecord<>(
                    "interacciones-user", 0, "bad-key-2", "{\"clientId\":\"\",\"itemId\":\"PROD-009\",\"action\":\"view\"}".getBytes(StandardCharsets.UTF_8)
            )).get(5, TimeUnit.SECONDS);

            // 3. Valid message right behind both poison pills on the EXACT SAME partition 0
            String validJson = objectMapper.writeValueAsString(
                    new InteractionEventDTO(survivorUser, "PROD-777", "SSD NVMe 2TB", "Almacenamiento", "purchase", null, 9999L)
            );
            rawProducer.send(new ProducerRecord<>(
                    "interacciones-user", 0, survivorUser, validJson.getBytes(StandardCharsets.UTF_8)
            )).get(5, TimeUnit.SECONDS);
        }

        try {
            ConsumerRecords<String, byte[]> dltRecords = KafkaTestUtils.getRecords(dltConsumer, Duration.ofSeconds(10), 2);
            assertThat(dltRecords.count()).isGreaterThanOrEqualTo(2);

            // Prove partition 0 kept advancing and processed the valid survivor message behind the poison pills
            List<RecomendacionEntity> survivorRecs = awaitUserRecommendations(survivorUser);
            assertThat(survivorRecs).extracting(RecomendacionEntity::getItemId).contains("PROD-777");
        } finally {
            dltConsumer.close();
        }
    }

    @Test
    @Order(3)
    void shouldCreateModifyInspectConsumerGroupsAndDeleteTopicsAgainstRealKafkaBroker() throws Exception {
        String topicName = "ep5-topic-" + UUID.randomUUID().toString().substring(0, 6);

        // 1. Create real topic with 3 partitions & retention.ms=300000
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<Map> createResp = restTemplate.postForEntity(
                "/api/v1/kafka/admin/topics",
                new HttpEntity<>(Map.of("name", topicName, "partitions", 3, "replicationFactor", 1, "retentionMs", "300000"), headers),
                Map.class
        );
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        // 2. Verify topic exists on real broker with 3 partitions
        Map<String, Object> createdTopic = findTopicInBrokerList(topicName);
        assertThat(createdTopic).isNotNull();
        assertThat(((Number) createdTopic.get("partitions")).intValue()).isEqualTo(3);
        assertThat(createdTopic.get("retentionMs")).isEqualTo("300000");

        // 3. Increase partitions to 4 and retentionMs to 600000 on real broker
        ResponseEntity<Map> updateResp = restTemplate.exchange(
                "/api/v1/kafka/admin/topics/" + topicName,
                HttpMethod.PUT,
                new HttpEntity<>(Map.of("partitions", 4, "retentionMs", "600000", "cleanupPolicy", "delete"), headers),
                Map.class
        );
        assertThat(updateResp.getStatusCode()).isEqualTo(HttpStatus.OK);

        Map<String, Object> updatedTopic = findTopicInBrokerList(topicName);
        assertThat(updatedTopic).isNotNull();
        assertThat(((Number) updatedTopic.get("partitions")).intValue()).isEqualTo(4);
        assertThat(updatedTopic.get("retentionMs")).isEqualTo("600000");

        // 4. Inspect real consumer groups & offsets/lag
        ResponseEntity<List<Map<String, Object>>> groupsResp = restTemplate.exchange(
                "/api/v1/kafka/admin/consumer-groups",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(groupsResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(groupsResp.getBody())
                .extracting(g -> String.valueOf(g.get("groupId")))
                .contains("recommendation-consumer-group");

        // 5. Inspect & reprocess real DLT records back into interactions topic
        String dltUser = "reprocess-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";
        String dltPayload = objectMapper.writeValueAsString(
                new InteractionEventDTO(dltUser, "PROD-888", "Switch PoE Reprocesado", "Redes", "purchase", null, System.currentTimeMillis())
        );
        try (KafkaProducer<String, byte[]> dltSeedProducer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class
        ))) {
            dltSeedProducer.send(new ProducerRecord<>(
                    "interacciones-user.DLT", 0, dltUser, dltPayload.getBytes(StandardCharsets.UTF_8)
            )).get(5, TimeUnit.SECONDS);
        }

        ResponseEntity<List<Map<String, Object>>> dltResp = restTemplate.exchange(
                "/api/v1/kafka/admin/dlt/interacciones-user.DLT?limit=20",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(dltResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(dltResp.getBody())
                .extracting(r -> String.valueOf(r.get("key")))
                .contains(dltUser);

        ResponseEntity<Map> reprocessResp = restTemplate.postForEntity(
                "/api/v1/kafka/admin/dlt/interacciones-user.DLT/reprocess?limit=20",
                null,
                Map.class
        );
        assertThat(reprocessResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) reprocessResp.getBody().get("republished")).intValue()).isGreaterThanOrEqualTo(1);
        assertThat(awaitUserRecommendations(dltUser))
                .extracting(RecomendacionEntity::getItemId)
                .contains("PROD-888");

        // 6. Delete topic on real broker and verify removal
        ResponseEntity<Map> deleteResp = restTemplate.exchange(
                "/api/v1/kafka/admin/topics/" + topicName,
                HttpMethod.DELETE,
                null,
                Map.class
        );
        assertThat(deleteResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(findTopicInBrokerList(topicName)).isNull();
    }

    private void postInteraction(InteractionEventDTO dto) {
        ResponseEntity<Map> resp = restTemplate.postForEntity("/api/v1/analytics/interacciones", dto, Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    }

    private JsonNode awaitSnapshotWithMinEvents(BlockingQueue<String> wsFrames, long expectedMinEvents) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000L;
        JsonNode last = null;
        while (System.currentTimeMillis() < deadline) {
            String frame = wsFrames.poll(1, TimeUnit.SECONDS);
            if (frame != null) {
                last = objectMapper.readTree(frame);
                if (last.has("totalEvents") && last.get("totalEvents").asLong() >= expectedMinEvents) {
                    return last;
                }
            }
        }
        throw new AssertionError("Timed out waiting for WebSocket snapshot with totalEvents >= " + expectedMinEvents + "; last=" + last);
    }

    private List<RecomendacionEntity> awaitUserRecommendations(String userId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000L;
        while (System.currentTimeMillis() < deadline) {
            ResponseEntity<List<RecomendacionEntity>> resp = restTemplate.exchange(
                    "/api/v1/analytics/recomendaciones?userId=" + userId,
                    HttpMethod.GET,
                    null,
                    new ParameterizedTypeReference<>() {}
            );
            if (resp.getBody() != null && resp.getBody().stream().anyMatch(r -> userId.equals(r.getClientId()))) {
                return resp.getBody();
            }
            Thread.sleep(150);
        }
        throw new AssertionError("Timed out waiting for recommendations of user " + userId);
    }

    private Map<String, Object> findTopicInBrokerList(String topicName) {
        ResponseEntity<List<Map<String, Object>>> resp = restTemplate.exchange(
                "/api/v1/kafka/admin/topics",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        if (resp.getBody() == null) {
            return null;
        }
        return resp.getBody().stream()
                .filter(row -> topicName.equals(row.get("name")))
                .findFirst()
                .orElse(null);
    }
}
