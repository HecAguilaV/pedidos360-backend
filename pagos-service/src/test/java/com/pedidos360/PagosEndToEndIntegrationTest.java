package com.pedidos360;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.config.PagosSchemaMigrator;
import com.pedidos360.domain.AlertaFraude;
import com.pedidos360.domain.EstadoPagoCliente;
import com.pedidos360.domain.Pago;
import com.pedidos360.event.FraudAlertEvent;
import com.pedidos360.event.IntentoPagoEvent;
import com.pedidos360.event.PagoProcesadoEvent;
import com.pedidos360.repository.AlertaFraudeRepository;
import com.pedidos360.repository.EstadoPagoClienteRepository;
import com.pedidos360.repository.PagoRepository;
import com.pedidos360.service.WebpayGatewayClient;
import com.pedidos360.service.WebpayGatewayClient.WebpayCommitResult;
import com.pedidos360.service.WebpayGatewayClient.WebpayCreateResult;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:pagose2e;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
@AutoConfigureMockMvc
@EmbeddedKafka(
        partitions = 3,
        topics = {
                "payment-attempts",
                "payment-attempts.DLT",
                "fraud-alerts",
                "fraud-alerts.DLT"
        }
)
@ActiveProfiles("dev")
@DirtiesContext
class PagosEndToEndIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private PagoRepository pagoRepository;

    @Autowired
    private EstadoPagoClienteRepository estadoRepository;

    @Autowired
    private AlertaFraudeRepository alertaRepository;

    @Autowired
    private PagosSchemaMigrator pagosSchemaMigrator;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private WebpayGatewayClient webpayGatewayClient;

    @MockitoBean
    private RabbitTemplate rabbitTemplate;

    @Test
    void shouldMigrateLegacyVarchar60ColumnAndPersistReal64CharTransbankToken() throws Exception {
        // Clear any 64-char rows from prior test methods before simulating legacy Unidad 2 VARCHAR(60) schema
        pagoRepository.deleteAllInBatch();
        jdbcTemplate.execute("ALTER TABLE pagos ALTER COLUMN transaccion_id TYPE VARCHAR(60)");

        String token64 = "01ab2c3d4e5f67890123456789abcdef0123456789abcdef0123456789abcdef";
        assertThat(token64).hasSize(64);

        Pago tooLongBeforeMigration = new Pago(901L, token64, "legacy@duoc.cl", new BigDecimal("25000"), "WEBPAY_PLUS", "PENDIENTE_WEBPAY", "P360-901", LocalDateTime.now());
        assertThatThrownBy(() -> pagoRepository.saveAndFlush(tooLongBeforeMigration))
                .isInstanceOf(DataIntegrityViolationException.class);

        // Run real startup schema migrator -> widens to VARCHAR(120)
        pagosSchemaMigrator.run(null);

        when(webpayGatewayClient.createTransaction(anyString(), anyString(), eq(25000.0), anyString()))
                .thenReturn(new WebpayCreateResult("https://webpay3gint.transbank.cl/webpayserver/initTransaction", token64));

        mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":902,\"clientId\":\"legacy@duoc.cl\",\"amount\":25000}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.token").value(token64));

        Pago persisted = pagoRepository.findByOrderId(902L).orElseThrow();
        assertThat(persisted.getTransaccionId()).isEqualTo(token64);
        assertThat(persisted.getMoneda()).isEqualTo("CLP");
    }

    @Test
    void shouldBlockSameStolenCardOnFourthAttemptAcrossDifferentUsersPersistSqlAndEmitRealKafkaEvents() throws Exception {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "fraud-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
        );
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, String> alertsConsumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer()
        ).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(alertsConsumer, "fraud-alerts");

        String stolenCard = "4051 8856 0044 6623";
        when(webpayGatewayClient.createTransaction(anyString(), anyString(), anyDouble(), anyString()))
                .thenAnswer(inv -> new WebpayCreateResult(
                        "https://webpay3gint.transbank.cl/init",
                        UUID.randomUUID().toString().replace("-", "") + UUID.randomUUID().toString().replace("-", "")
                ));

        try {
            // Attempts 1, 2, 3 with the SAME card across 3 different customer emails -> ALLOWED
            for (int i = 1; i <= 3; i++) {
                mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"orderId\":" + (200 + i) + ",\"clientId\":\"buyer" + i + "@duoc.cl\",\"amount\":49990,\"cardNumber\":\"" + stolenCard + "\"}"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.attemptsInWindow").value(i));
            }

            // 4th attempt within 10s with the SAME card -> HTTP 429 + SQL persistence + Kafka fraud-alerts
            String blockedResponse = mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"orderId\":204,\"clientId\":\"buyer4@duoc.cl\",\"amount\":49990,\"cardNumber\":\"" + stolenCard + "\"}"))
                    .andExpect(status().isTooManyRequests())
                    .andExpect(jsonPath("$.blocked").value(true))
                    .andExpect(jsonPath("$.attemptCount").value(4))
                    .andExpect(jsonPath("$.cardMasked").value("4051 **** **** 6623"))
                    .andReturn().getResponse().getContentAsString();

            String entityKey = objectMapper.readTree(blockedResponse).get("entityKey").asText();
            assertThat(entityKey).startsWith("CARD-");

            // Verify real SQL state in estado_pago_cliente and alertas_fraude
            EstadoPagoCliente estadoSql = estadoRepository.findById(entityKey).orElseThrow();
            assertThat(estadoSql.isBloqueado()).isTrue();
            assertThat(estadoSql.getCantidadIntentos()).isEqualTo(4);
            assertThat(estadoSql.getBloqueadoHasta()).isAfter(LocalDateTime.now().plusMinutes(25));

            assertThat(alertaRepository.findTop50ByOrderByCreadoEnDesc())
                    .anySatisfy(alerta -> {
                        assertThat(alerta.getIdClave()).isEqualTo(entityKey);
                        assertThat(alerta.getCantidadIntentos()).isEqualTo(4);
                        assertThat(alerta.getTarjetaEnmascarada()).isEqualTo("4051 **** **** 6623");
                    });

            // Verify real FraudAlertEvent arrived on Kafka 'fraud-alerts' wire
            ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(alertsConsumer, Duration.ofSeconds(10), 1);
            boolean matchedAlert = false;
            for (ConsumerRecord<String, String> rec : records) {
                FraudAlertEvent wireEvent = objectMapper.readValue(rec.value(), FraudAlertEvent.class);
                if ("4051 **** **** 6623".equals(wireEvent.cardMasked()) && Integer.valueOf(4).equals(wireEvent.attemptCount())) {
                    matchedAlert = true;
                    break;
                }
            }
            assertThat(matchedAlert).isTrue();

            // Verify Admin unblock endpoint clears block and allows subsequent attempt
            mockMvc.perform(post("/api/v1/pagos/antifraude/desbloquear/" + entityKey))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.unblocked").value(true));

            mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"orderId\":205,\"clientId\":\"buyer5@duoc.cl\",\"amount\":49990,\"cardNumber\":\"" + stolenCard + "\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.attemptsInWindow").value(1));
        } finally {
            alertsConsumer.close();
        }
    }

    @Test
    void shouldCompleteWebpayLifecycleEnforceIdempotentCommitAndSurviveRabbitMqOutage() throws Exception {
        String tokenWs = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
        String card = "3700 0000 0002 032";
        doNothing().when(rabbitTemplate).convertAndSend(anyString(), anyString(), any(Object.class));

        when(webpayGatewayClient.createTransaction(anyString(), anyString(), eq(129990.0), anyString()))
                .thenReturn(new WebpayCreateResult("https://webpay3gint.transbank.cl/init", tokenWs));

        // 2 attempts before commit -> card counter at 2
        mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":500,\"clientId\":\"comprador@duoc.cl\",\"amount\":129990,\"cardNumber\":\"" + card + "\"}"))
                .andExpect(status().isOk());

        when(webpayGatewayClient.commitTransaction(tokenWs))
                .thenReturn(new WebpayCommitResult("AUTHORIZED", 0, "P360-500-OK", "comprador@duoc.cl", 129990.0, "AUTH777", "2032", "VN"));

        // 1st commit -> 200 OK, SQL APROBADO, RabbitMQ P2P emitted, card velocity reset to 0
        mockMvc.perform(post("/api/v1/pagos/webpay/commit").param("token_ws", tokenWs))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.approved").value(true))
                .andExpect(jsonPath("$.pagoEstado").value("APROBADO"));

        // 2nd commit (browser F5 refresh) -> 200 OK idempotent, Transbank commitTransaction NOT called a second time
        mockMvc.perform(post("/api/v1/pagos/webpay/commit").param("token_ws", tokenWs))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.approved").value(true));
        verify(webpayGatewayClient, times(1)).commitTransaction(tokenWs);

        // Re-initiating Webpay on already-paid order #500 -> 409 CONFLICT (never overwrites APROBADO)
        mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":500,\"clientId\":\"comprador@duoc.cl\",\"amount\":129990,\"cardNumber\":\"" + card + "\"}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value("ALREADY_PAID"));

        Pago sqlPago500 = pagoRepository.findByOrderId(500L).orElseThrow();
        assertThat(sqlPago500.getEstado()).isEqualTo("APROBADO");
        ArgumentCaptor<PagoProcesadoEvent> p2pCaptor = ArgumentCaptor.forClass(PagoProcesadoEvent.class);
        verify(rabbitTemplate, times(1)).convertAndSend(eq("payments.direct.exchange"), eq("pago.procesado"), p2pCaptor.capture());
        assertThat(p2pCaptor.getValue().orderId()).isEqualTo(500L);

        // RabbitMQ outage during commit on order #501 -> irreversible Transbank charge MUST still persist in SQL!
        String tokenOutage = "1111222233334444555566667777888899990000aaaabbbbccccddddeeeeffff";
        when(webpayGatewayClient.createTransaction(anyString(), anyString(), eq(89990.0), anyString()))
                .thenReturn(new WebpayCreateResult("https://webpay3gint.transbank.cl/init", tokenOutage));
        when(webpayGatewayClient.commitTransaction(tokenOutage))
                .thenReturn(new WebpayCommitResult("AUTHORIZED", 0, "P360-501-OUT", "comprador@duoc.cl", 89990.0, "AUTH888", "2032", "VN"));
        doThrow(new AmqpException("Simulated RabbitMQ outage"))
                .when(rabbitTemplate).convertAndSend(anyString(), anyString(), any(Object.class));

        mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":501,\"clientId\":\"comprador@duoc.cl\",\"amount\":89990}"))
                .andExpect(status().isOk());
        mockMvc.perform(post("/api/v1/pagos/webpay/commit").param("token_ws", tokenOutage))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.pagoEstado").value("APROBADO"));

        assertThat(pagoRepository.findByOrderId(501L).orElseThrow().getEstado()).isEqualTo("APROBADO");
    }

    @Test
    void shouldBlockUserOnFourthRapidWebpayAttemptWithoutCardNumberEvenWhenEarlierOrdersSucceeded() throws Exception {
        String rapidUser = "rapid-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";
        doNothing().when(rabbitTemplate).convertAndSend(anyString(), anyString(), any(Object.class));

        when(webpayGatewayClient.createTransaction(anyString(), anyString(), anyDouble(), anyString()))
                .thenAnswer(inv -> new WebpayCreateResult(
                        "https://webpay3gint.transbank.cl/init",
                        UUID.randomUUID().toString().replace("-", "") + UUID.randomUUID().toString().replace("-", "")
                ));

        // 3 rapid Webpay checkouts by the SAME user without raw cardNumber -> all 3 initiate + commit OK
        for (int i = 1; i <= 3; i++) {
            String initJson = mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"orderId\":" + (600 + i) + ",\"clientId\":\"" + rapidUser + "\",\"amount\":19990}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.attemptsInWindow").value(i))
                    .andReturn().getResponse().getContentAsString();
            String tok = objectMapper.readTree(initJson).get("token").asText();

            when(webpayGatewayClient.commitTransaction(tok))
                    .thenReturn(new WebpayCommitResult("AUTHORIZED", 0, "P360-" + (600 + i), rapidUser, 19990.0, "AUTH" + i, "6623", "VN"));

            mockMvc.perform(post("/api/v1/pagos/webpay/commit").param("token_ws", tok))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.approved").value(true));
        }

        // 4th rapid attempt within the 60s window MUST block the user (CLIENT-<email>) with HTTP 429
        String blockedBody = mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":604,\"clientId\":\"" + rapidUser + "\",\"amount\":19990}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.blocked").value(true))
                .andExpect(jsonPath("$.attemptCount").value(4))
                .andReturn().getResponse().getContentAsString();

        String entityKey = objectMapper.readTree(blockedBody).get("entityKey").asText();
        assertThat(entityKey).isEqualTo("CLIENT-" + rapidUser);
        assertThat(estadoRepository.findById(entityKey).orElseThrow().isBloqueado()).isTrue();

        // /antifraude/validar (used by Consola TI "Probar Antifraude (4x)") must also work without cardNumber
        String burstUser = "burst-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";
        for (int i = 1; i <= 3; i++) {
            mockMvc.perform(post("/api/v1/pagos/antifraude/validar")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"clientId\":\"" + burstUser + "\",\"orderId\":" + (900 + i) + ",\"amount\":29990}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.blocked").value(false))
                    .andExpect(jsonPath("$.entityKey").value("CLIENT-" + burstUser))
                    .andExpect(jsonPath("$.attemptsInWindow").value(i));
        }
        mockMvc.perform(post("/api/v1/pagos/antifraude/validar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"clientId\":\"" + burstUser + "\",\"orderId\":904,\"amount\":29990}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.blocked").value(true))
                .andExpect(jsonPath("$.entityKey").value("CLIENT-" + burstUser))
                .andExpect(jsonPath("$.attemptCount").value(4));
    }

    @Test
    void shouldConsumeExternalKafkaPaymentAttemptsBlockVelocityAndRouteCorruptBytesToDlt() throws Exception {
        Map<String, Object> dltProps = KafkaTestUtils.consumerProps(
                "pagos-dlt-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
        );
        dltProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, byte[]> dltConsumer = new DefaultKafkaConsumerFactory<>(
                dltProps, new StringDeserializer(), new ByteArrayDeserializer()
        ).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(dltConsumer, "payment-attempts.DLT");

        Map<String, Object> rawProducerProps = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class
        );

        String externalEntityKey = "CARD-kafkaext-" + UUID.randomUUID().toString().substring(0, 6);
        long nowMs = System.currentTimeMillis();

        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(rawProducerProps)) {
            // 1. Corrupt non-JSON payload -> must route to payment-attempts.DLT
            producer.send(new ProducerRecord<>(
                    "payment-attempts", 0, "corrupt-key", "<<<INVALID-JSON-PAYMENT>>>".getBytes(StandardCharsets.UTF_8)
            )).get(5, TimeUnit.SECONDS);

            // 2. 4 valid external payment attempts within 2 seconds -> must trigger SQL block via PaymentVelocityKafkaListener
            for (int i = 1; i <= 4; i++) {
                IntentoPagoEvent evt = new IntentoPagoEvent(
                        UUID.randomUUID().toString(),
                        externalEntityKey,
                        "kafka-attacker@duoc.cl",
                        "5186 **** **** 0568",
                        800L + i,
                        new BigDecimal("19990"),
                        "KAFKA_EXTERNAL",
                        nowMs + (i * 200L)
                );
                producer.send(new ProducerRecord<>(
                        "payment-attempts", 0, externalEntityKey, objectMapper.writeValueAsBytes(evt)
                )).get(5, TimeUnit.SECONDS);
            }
        }

        try {
            ConsumerRecords<String, byte[]> dltRecords = KafkaTestUtils.getRecords(dltConsumer, Duration.ofSeconds(10), 1);
            assertThat(dltRecords.count()).isGreaterThanOrEqualTo(1);

            // Wait up to 10s for PaymentVelocityKafkaListener to persist the block in SQL
            long deadline = System.currentTimeMillis() + 10_000L;
            EstadoPagoCliente blockedState = null;
            while (System.currentTimeMillis() < deadline) {
                blockedState = estadoRepository.findById(externalEntityKey).orElse(null);
                if (blockedState != null && blockedState.isBloqueado()) {
                    break;
                }
                Thread.sleep(150);
            }
            assertThat(blockedState).isNotNull();
            assertThat(blockedState.isBloqueado()).isTrue();
            assertThat(blockedState.getCantidadIntentos()).isEqualTo(4);
            assertThat(alertaRepository.findTop50ByOrderByCreadoEnDesc())
                    .extracting(AlertaFraude::getIdClave)
                    .contains(externalEntityKey);
        } finally {
            dltConsumer.close();
        }
    }
}
