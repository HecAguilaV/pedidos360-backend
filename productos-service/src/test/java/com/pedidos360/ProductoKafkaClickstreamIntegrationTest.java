package com.pedidos360;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.event.ClickstreamInteractionEvent;
import com.pedidos360.model.Producto;
import com.pedidos360.repository.ProductoRepository;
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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:productose2e;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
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
class ProductoKafkaClickstreamIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ProductoRepository productoRepository;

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
    void shouldPublishSnappyCompressedViewEventsOnGetByIdAndPostVistaWithAccurateCategoryAndNeverOn404OrCatalogList() throws Exception {
        Consumer<String, String> consumer = createInteractionsConsumer();
        try {
            Producto seededLaptop = productoRepository.findByCodigo("PROD-001").orElseThrow();

            // Create a peripheral whose Spanish description contains "opción" & "recepción" (substrings "pc")
            String createBody = """
                    {
                      "codigo": "PROD-MOUSE-OPC",
                      "nombre": "Mouse Óptico Pro",
                      "descripcion": "Mouse inalámbrico con opción Bluetooth y recepción USB",
                      "precio": 34990,
                      "stock": 25
                    }
                    """;
            String createdJson = mockMvc.perform(post("/api/v1/productos")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(createBody))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.codigo").value("PROD-MOUSE-OPC"))
                    .andReturn().getResponse().getContentAsString();
            long mouseId = objectMapper.readTree(createdJson).get("id").asLong();

            // 1. GET /api/v1/productos/{id} with X-User-Id -> publishes "view" (weight 1.0) keyed by clientId
            mockMvc.perform(get("/api/v1/productos/" + seededLaptop.getId())
                            .header("X-User-Id", "comprador1@duoc.cl"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.codigo").value("PROD-001"));

            // 2. POST /api/v1/productos/{id}/vista?userId=... -> 202 Accepted + publishes "view" (weight 1.0)
            mockMvc.perform(post("/api/v1/productos/" + mouseId + "/vista")
                            .param("userId", "comprador2@duoc.cl"))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.status").value("VIEW_PUBLISHED"))
                    .andExpect(jsonPath("$.clientId").value("comprador2@duoc.cl"));

            // 3. Non-existent IDs (404) and catalog listing (GET /api/v1/productos) MUST NOT emit clickstream events
            mockMvc.perform(get("/api/v1/productos/999999").header("X-User-Id", "ghost@duoc.cl"))
                    .andExpect(status().isNotFound());
            mockMvc.perform(post("/api/v1/productos/999999/vista").header("X-User-Id", "ghost@duoc.cl"))
                    .andExpect(status().isNotFound());
            mockMvc.perform(get("/api/v1/productos").header("X-User-Id", "ghost@duoc.cl"))
                    .andExpect(status().isOk());

            List<ConsumerRecord<String, String>> collected = pollRecords(consumer, 2, Duration.ofSeconds(10));
            assertThat(collected).hasSizeGreaterThanOrEqualTo(2);

            List<ClickstreamInteractionEvent> events = new ArrayList<>();
            for (ConsumerRecord<String, String> rec : collected) {
                assertThat(rec.key()).isNotEqualTo("ghost@duoc.cl");
                events.add(objectMapper.readValue(rec.value(), ClickstreamInteractionEvent.class));
            }

            assertThat(events).anySatisfy(evt -> {
                assertThat(evt.clientId()).isEqualTo("comprador1@duoc.cl");
                assertThat(evt.itemId()).isEqualTo("PROD-001");
                assertThat(evt.action()).isEqualTo("view");
                assertThat(evt.weight()).isEqualTo(1.0);
                assertThat(evt.category()).isEqualTo("Computadores");
            });

            assertThat(events).anySatisfy(evt -> {
                assertThat(evt.clientId()).isEqualTo("comprador2@duoc.cl");
                assertThat(evt.itemId()).isEqualTo("PROD-MOUSE-OPC");
                assertThat(evt.action()).isEqualTo("view");
                assertThat(evt.weight()).isEqualTo(1.0);
                assertThat(evt.category()).isEqualTo("Perifericos");
            });

            assertThat(events).noneMatch(evt -> "ghost@duoc.cl".equals(evt.clientId()));
        } finally {
            consumer.close();
        }
    }

    private Consumer<String, String> createInteractionsConsumer() {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                "productos-clickstream-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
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
        // Drain one additional short window to detect any spurious extra events (e.g. ghost@duoc.cl)
        ConsumerRecords<String, String> trailing = consumer.poll(Duration.ofMillis(300));
        trailing.forEach(results::add);
        return results;
    }
}
