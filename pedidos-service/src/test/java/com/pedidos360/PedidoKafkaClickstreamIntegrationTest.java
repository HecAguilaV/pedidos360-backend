package com.pedidos360;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.config.RabbitMQConfig;
import com.pedidos360.event.ClickstreamInteractionEvent;
import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.model.Pedido;
import com.pedidos360.repository.PedidoRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.AmqpException;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:pedidose2e;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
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
class PedidoKafkaClickstreamIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private PedidoRepository pedidoRepository;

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
    void shouldCommitOrderToSqlEmitRabbitMqEventAndPublishWeightedPurchaseEventsPerItemEvenUnderRabbitMqOutage() throws Exception {
        Consumer<String, String> consumer = createInteractionsConsumer();
        doNothing().when(rabbitTemplate).convertAndSend(any(String.class), any(String.class), any(Object.class));

        try {
            // 1. Multi-item order -> SQL commit + RabbitMQ orden.creada + 2 Kafka "purchase" events (weight 3.0)
            String orderJson = """
                    {
                      "cliente": "Carlos Soto",
                      "clienteEmail": "carlos@duoc.cl",
                      "estado": "PENDIENTE",
                      "total": 1899980,
                      "items": [
                        {
                          "productCode": "PROD-001",
                          "productName": "Laptop Pro 16",
                          "quantity": 1,
                          "unitPrice": 1499990
                        },
                        {
                          "productCode": "PROD-004",
                          "productName": "Monitor 27 UHD",
                          "quantity": 1,
                          "unitPrice": 399990
                        }
                      ]
                    }
                    """;

            String createdBody = mockMvc.perform(post("/api/v1/pedidos")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(orderJson))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.clienteEmail").value("carlos@duoc.cl"))
                    .andReturn().getResponse().getContentAsString();
            long orderId = objectMapper.readTree(createdBody).get("id").asLong();

            Pedido persisted = pedidoRepository.findById(orderId).orElseThrow();
            assertThat(persisted.getItems()).hasSize(2);

            ArgumentCaptor<OrdenCreadaEvent> rabbitCaptor = ArgumentCaptor.forClass(OrdenCreadaEvent.class);
            verify(rabbitTemplate, times(1)).convertAndSend(
                    eq(RabbitMQConfig.ORDERS_EXCHANGE),
                    eq(RabbitMQConfig.ROUTING_KEY_ORDER_CREATED),
                    rabbitCaptor.capture()
            );
            assertThat(rabbitCaptor.getValue().orderId()).isEqualTo(orderId);
            assertThat(rabbitCaptor.getValue().items()).hasSize(2);

            // 2. Simulate RabbitMQ broker outage in afterCommit() AND resolve X-User-Id header when clienteEmail omitted
            doThrow(new AmqpException("Simulated RabbitMQ outage during checkout"))
                    .when(rabbitTemplate)
                    .convertAndSend(eq(RabbitMQConfig.ORDERS_EXCHANGE), eq(RabbitMQConfig.ROUTING_KEY_ORDER_CREATED), any(Object.class));

            String outageOrderJson = """
                    {
                      "cliente": "Compradora Resiliente",
                      "estado": "PENDIENTE",
                      "total": 89990,
                      "items": [
                        {
                          "productCode": "PROD-003",
                          "productName": "Teclado Mecánico con opción RGB",
                          "quantity": 1,
                          "unitPrice": 89990
                        }
                      ]
                    }
                    """;

            String outageCreatedBody = mockMvc.perform(post("/api/v1/pedidos")
                            .header("X-User-Id", "resiliente@duoc.cl")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(outageOrderJson))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.clienteEmail").value("resiliente@duoc.cl"))
                    .andReturn().getResponse().getContentAsString();
            long outageOrderId = objectMapper.readTree(outageCreatedBody).get("id").asLong();
            assertThat(pedidoRepository.findById(outageOrderId)).isPresent();

            // Verify all 3 real "purchase" events arrived on Kafka 'interacciones-user'
            List<ConsumerRecord<String, String>> records = pollRecords(consumer, 3, Duration.ofSeconds(10));
            List<ClickstreamInteractionEvent> events = new ArrayList<>();
            for (ConsumerRecord<String, String> rec : records) {
                ClickstreamInteractionEvent evt = objectMapper.readValue(rec.value(), ClickstreamInteractionEvent.class);
                assertThat(rec.key()).isEqualTo(evt.clientId());
                events.add(evt);
            }

            assertThat(events).filteredOn(e -> "carlos@duoc.cl".equals(e.clientId()))
                    .hasSize(2)
                    .allSatisfy(e -> {
                        assertThat(e.action()).isEqualTo("purchase");
                        assertThat(e.weight()).isEqualTo(3.0);
                    });
            assertThat(events).anySatisfy(e -> {
                assertThat(e.clientId()).isEqualTo("carlos@duoc.cl");
                assertThat(e.itemId()).isEqualTo("PROD-001");
                assertThat(e.category()).isEqualTo("Computadores");
            });
            assertThat(events).anySatisfy(e -> {
                assertThat(e.clientId()).isEqualTo("carlos@duoc.cl");
                assertThat(e.itemId()).isEqualTo("PROD-004");
                assertThat(e.category()).isEqualTo("Monitores");
            });

            // Even though RabbitMQ threw AmqpException in afterCommit(), Kafka purchase event STILL published!
            assertThat(events).anySatisfy(e -> {
                assertThat(e.clientId()).isEqualTo("resiliente@duoc.cl");
                assertThat(e.itemId()).isEqualTo("PROD-003");
                assertThat(e.action()).isEqualTo("purchase");
                assertThat(e.weight()).isEqualTo(3.0);
                assertThat(e.category()).isEqualTo("Perifericos");
            });
        } finally {
            consumer.close();
        }
    }

    private Consumer<String, String> createInteractionsConsumer() {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                "pedidos-clickstream-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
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
        return results;
    }
}
