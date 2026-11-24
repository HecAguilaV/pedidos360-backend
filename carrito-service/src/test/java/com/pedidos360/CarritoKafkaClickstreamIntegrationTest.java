package com.pedidos360;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.domain.CartItem;
import com.pedidos360.event.ClickstreamInteractionEvent;
import com.pedidos360.repository.CartItemRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:carritoe2e;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 3, topics = {"interacciones-user"})
@ActiveProfiles("dev")
@DirtiesContext
class CarritoKafkaClickstreamIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private CartItemRepository cartItemRepository;

    @Autowired
    private ProducerFactory<String, Object> producerFactory;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private RabbitTemplate rabbitTemplate;

    @Test
    void shouldConfigureTunedIdempotentSnappyKafkaProducer() {
        Map<String, Object> config = producerFactory.getConfigurationProperties();
        assertThat(config.get(ProducerConfig.ACKS_CONFIG)).isEqualTo("all");
        assertThat(config.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)).isEqualTo(true);
        assertThat(config.get(ProducerConfig.BATCH_SIZE_CONFIG)).isEqualTo(32768);
        assertThat(config.get(ProducerConfig.LINGER_MS_CONFIG)).isEqualTo(20);
        assertThat(config.get(ProducerConfig.COMPRESSION_TYPE_CONFIG)).isEqualTo("snappy");
        assertThat(config.get(ProducerConfig.MAX_BLOCK_MS_CONFIG)).isEqualTo(1500);
    }

    @Test
    void shouldPersistCartInSqlAndPublishWeightedCartEventsOnlyOnAddAndQuantityIncrease() throws Exception {
        Consumer<String, String> consumer = createInteractionsConsumer();
        String buyer = "ana@duoc.cl";
        try {
            // 1. Add item -> 201 Created + SQL row + 1st Kafka "cart" event (weight 2.0)
            String addBody = """
                    {
                      "productCode": "PROD-002",
                      "productName": "Mouse Logitech MX con opción USB",
                      "unitPrice": 29990,
                      "quantity": 1
                    }
                    """;
            String createdJson = mockMvc.perform(post("/api/v1/carrito/items")
                            .header("X-User-Id", buyer)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(addBody))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.productCode").value("PROD-002"))
                    .andExpect(jsonPath("$.quantity").value(1))
                    .andReturn().getResponse().getContentAsString();
            long itemId = objectMapper.readTree(createdJson).get("id").asLong();

            CartItem sqlAfterAdd = cartItemRepository.findByIdAndUserId(itemId, buyer).orElseThrow();
            assertThat(sqlAfterAdd.getQuantity()).isEqualTo(1);

            // 2. Increase quantity from 1 -> 3 -> 200 OK + SQL updated + 2nd Kafka "cart" event
            mockMvc.perform(put("/api/v1/carrito/items/" + itemId)
                            .header("X-User-Id", buyer)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"quantity\":3}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.quantity").value(3));
            assertThat(cartItemRepository.findByIdAndUserId(itemId, buyer).orElseThrow().getQuantity()).isEqualTo(3);

            // 3. Decrease quantity from 3 -> 1 -> 200 OK + SQL updated, MUST NOT emit a 3rd "cart" event
            mockMvc.perform(put("/api/v1/carrito/items/" + itemId)
                            .header("X-User-Id", buyer)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"quantity\":1}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.quantity").value(1));

            // 4. Invalid payload -> 400 Bad Request, MUST NOT persist or emit to Kafka
            mockMvc.perform(post("/api/v1/carrito/items")
                            .header("X-User-Id", "invalid@duoc.cl")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"productCode\":\"\",\"productName\":\"\",\"unitPrice\":-5,\"quantity\":0}"))
                    .andExpect(status().isBadRequest());
            assertThat(cartItemRepository.findByUserIdOrderByCreatedAtDesc("invalid@duoc.cl")).isEmpty();

            // 5. Delete item -> 204 No Content, MUST NOT emit a "cart" event
            mockMvc.perform(delete("/api/v1/carrito/items/" + itemId).header("X-User-Id", buyer))
                    .andExpect(status().isNoContent());
            assertThat(cartItemRepository.findByIdAndUserId(itemId, buyer)).isEmpty();

            List<ConsumerRecord<String, String>> records = pollRecords(consumer, 2, Duration.ofSeconds(10));
            List<ClickstreamInteractionEvent> buyerEvents = new ArrayList<>();
            for (ConsumerRecord<String, String> rec : records) {
                assertThat(rec.key()).isNotEqualTo("invalid@duoc.cl");
                if (buyer.equals(rec.key())) {
                    buyerEvents.add(objectMapper.readValue(rec.value(), ClickstreamInteractionEvent.class));
                }
            }

            // Exactly 2 "cart" events for ana@duoc.cl (1 on addItem, 1 on quantity increase 1->3; 0 on decrease 3->1 or delete)
            assertThat(buyerEvents).hasSize(2);
            assertThat(buyerEvents).allSatisfy(evt -> {
                assertThat(evt.clientId()).isEqualTo(buyer);
                assertThat(evt.itemId()).isEqualTo("PROD-002");
                assertThat(evt.action()).isEqualTo("cart");
                assertThat(evt.weight()).isEqualTo(2.0);
                assertThat(evt.category()).isEqualTo("Perifericos");
            });
        } finally {
            consumer.close();
        }
    }

    private Consumer<String, String> createInteractionsConsumer() {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                "carrito-clickstream-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
        );
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()
        ).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "interacciones-user");
        return consumer;
    }

    private static List<ConsumerRecord<String, String>> pollRecords(
            Consumer<String, String> consumer, int minExpected, Duration timeout) {
        List<ConsumerRecord<String, String>> results = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline && results.size() < minExpected) {
            ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(250));
            batch.forEach(results::add);
        }
        ConsumerRecords<String, String> trailing = consumer.poll(Duration.ofMillis(350));
        trailing.forEach(results::add);
        return results;
    }
}
