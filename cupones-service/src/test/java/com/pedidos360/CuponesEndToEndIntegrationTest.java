package com.pedidos360;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.controller.dto.CuponRequest;
import com.pedidos360.controller.dto.ValidarCuponRequest;
import com.pedidos360.controller.dto.ValidarCuponResponse;
import com.pedidos360.domain.Cupon;
import com.pedidos360.domain.TipoDescuento;
import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.listener.OrderCouponRedemptionListener;
import com.pedidos360.repository.CuponRepository;
import com.pedidos360.repository.RedencionCuponRepository;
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
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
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
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:h2:mem:cupones_e2e;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "spring.datasource.driver-class-name=org.h2.Driver",
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
                "spring.rabbitmq.listener.simple.auto-startup=false",
                "management.health.rabbit.enabled=false",
                "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
        }
)
@EmbeddedKafka(
        partitions = 3,
        topics = {
                "cupones-eventos",
                "cupones-eventos.DLT",
                "interacciones-user",
                "interacciones-user.DLT",
                "fraud-alerts",
                "fraud-alerts.DLT"
        }
)
@ActiveProfiles("dev")
@DirtiesContext
class CuponesEndToEndIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private OrderCouponRedemptionListener rabbitListener;

    @Autowired
    private CuponRepository cuponRepository;

    @Autowired
    private RedencionCuponRepository redencionRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private RabbitTemplate rabbitTemplate;

    @Test
    void shouldExposeVersionHeadersValidateCouponsCrudAndPublishKafkaEvents() throws Exception {
        ResponseEntity<Map> versionResp = restTemplate.getForEntity("/api/v1/cupones/version", Map.class);
        assertThat(versionResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(versionResp.getHeaders().getFirst("X-API-Version")).isEqualTo("1.0.0");
        assertThat(versionResp.getBody()).containsEntry("apiVersion", "v1");
        assertThat(versionResp.getBody()).containsEntry("semanticVersion", "1.0.0");

        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "cupon-events-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
        );
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer()
        ).createConsumer();
        embeddedKafkaBroker.consumeFromEmbeddedTopics(consumer, "cupones-eventos", "interacciones-user");

        try {
            // 1. Valid coupon DUOC10 -> 10% OFF on 10000 = 9000
            ValidarCuponRequest validReq = new ValidarCuponRequest("duoc10", new BigDecimal("10000"), "buyer@duoc.cl");
            ResponseEntity<ValidarCuponResponse> validResp = restTemplate.postForEntity(
                    "/api/v1/cupones/validar", validReq, ValidarCuponResponse.class
            );
            assertThat(validResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(validResp.getHeaders().getFirst("X-API-Version")).isEqualTo("1.0.0");
            assertThat(validResp.getBody()).isNotNull();
            assertThat(validResp.getBody().valido()).isTrue();
            assertThat(validResp.getBody().descuentoAplicado()).isEqualByComparingTo("1000");
            assertThat(validResp.getBody().montoFinal()).isEqualByComparingTo("9000");

            ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), 2);
            boolean sawCouponEvent = false;
            boolean sawInteraction = false;
            for (ConsumerRecord<String, String> rec : records) {
                if ("cupones-eventos".equals(rec.topic()) && rec.value().contains("CUPON_VALIDADO")) {
                    sawCouponEvent = true;
                }
                if ("interacciones-user".equals(rec.topic()) && rec.value().contains("coupon_apply")) {
                    sawInteraction = true;
                }
            }
            assertThat(sawCouponEvent).isTrue();
            assertThat(sawInteraction).isTrue();

            // 2. Expired coupon and minimum amount failure
            ResponseEntity<ValidarCuponResponse> expResp = restTemplate.postForEntity(
                    "/api/v1/cupones/validar",
                    new ValidarCuponRequest("EXPIRADO20", new BigDecimal("50000"), "buyer@duoc.cl"),
                    ValidarCuponResponse.class
            );
            assertThat(expResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(expResp.getBody().valido()).isFalse();
            assertThat(expResp.getBody().mensaje()).contains("expir");

            ResponseEntity<ValidarCuponResponse> minResp = restTemplate.postForEntity(
                    "/api/v1/cupones/validar",
                    new ValidarCuponRequest("TECHO5000", new BigDecimal("10000"), "buyer@duoc.cl"),
                    ValidarCuponResponse.class
            );
            assertThat(minResp.getBody().valido()).isFalse();
            assertThat(minResp.getBody().mensaje()).contains("25000");

            // 3. Admin CRUD lifecycle + duplicate/percentage validation
            String code = "CYBER" + UUID.randomUUID().toString().substring(0, 5).toUpperCase();
            CuponRequest createReq = new CuponRequest(
                    code, "Descuento Cyber", TipoDescuento.PORCENTAJE,
                    new BigDecimal("25"), new BigDecimal("5000"), 10, true, LocalDateTime.now().plusDays(15)
            );
            ResponseEntity<Cupon> created = restTemplate.postForEntity("/api/v1/cupones", createReq, Cupon.class);
            assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            Long createdId = created.getBody().getId();

            ResponseEntity<Map> dupResp = restTemplate.postForEntity("/api/v1/cupones", createReq, Map.class);
            assertThat(dupResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

            CuponRequest badPct = new CuponRequest(
                    "BADPCT999", "Invalido", TipoDescuento.PORCENTAJE,
                    new BigDecimal("150"), BigDecimal.ZERO, 10, true, null
            );
            ResponseEntity<Map> badResp = restTemplate.postForEntity("/api/v1/cupones", badPct, Map.class);
            assertThat(badResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

            restTemplate.delete("/api/v1/cupones/" + createdId);
            ResponseEntity<List<Cupon>> listAfter = restTemplate.exchange(
                    "/api/v1/cupones", HttpMethod.GET, null, new ParameterizedTypeReference<>() {}
            );
            assertThat(listAfter.getBody()).extracting(Cupon::getCodigo).doesNotContain(code);
        } finally {
            consumer.close();
        }
    }

    @Test
    void shouldConsumeRetentionStreamAndFraudAlertsAndRouteCorruptAlertsToDlt() throws Exception {
        String retentionClient = "ret-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";
        String fraudClient = "fraud-" + UUID.randomUUID().toString().substring(0, 6) + "@duoc.cl";

        Map<String, Object> dltProps = KafkaTestUtils.consumerProps(
                "fraud-dlt-verifier-" + UUID.randomUUID(), "false", embeddedKafkaBroker
        );
        dltProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, byte[]> dltConsumer = new DefaultKafkaConsumerFactory<>(
                dltProps, new StringDeserializer(), new ByteArrayDeserializer()
        ).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(dltConsumer, "fraud-alerts.DLT");

        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class
        ))) {
            // 1. Send 3 non-purchase views on interacciones-user -> triggers retention suggestion
            for (int i = 0; i < 3; i++) {
                byte[] viewJson = objectMapper.writeValueAsBytes(Map.of(
                        "clientId", retentionClient,
                        "itemId", "PROD-00" + (i + 1),
                        "action", "view"
                ));
                producer.send(new ProducerRecord<>("interacciones-user", retentionClient, viewJson)).get(5, TimeUnit.SECONDS);
            }

            // 2. Send poison pill on fraud-alerts followed by valid fraud alert on same partition 0
            producer.send(new ProducerRecord<>(
                    "fraud-alerts", 0, "bad-fraud", "<<<NOT_JSON>>>".getBytes(StandardCharsets.UTF_8)
            )).get(5, TimeUnit.SECONDS);
            byte[] fraudJson = objectMapper.writeValueAsBytes(Map.of(
                    "clientId", fraudClient,
                    "reason", "Mas de 3 intentos en 10 segundos"
            ));
            producer.send(new ProducerRecord<>("fraud-alerts", 0, fraudClient, fraudJson)).get(5, TimeUnit.SECONDS);
        }

        try {
            ConsumerRecords<String, byte[]> dltRecords = KafkaTestUtils.getRecords(dltConsumer, Duration.ofSeconds(10), 1);
            assertThat(dltRecords.count()).isGreaterThanOrEqualTo(1);

            // Poll /sugerido until retention consumer catches up
            Map<?, ?> suggested = null;
            long deadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < deadline) {
                ResponseEntity<Map> resp = restTemplate.getForEntity(
                        "/api/v1/cupones/sugerido?clientId=" + retentionClient, Map.class
                );
                if (resp.getBody() != null && Boolean.TRUE.equals(resp.getBody().get("sugerido"))) {
                    suggested = resp.getBody();
                    break;
                }
                Thread.sleep(200);
            }
            assertThat(suggested).isNotNull();
            assertThat(suggested.get("codigo")).isEqualTo("DUOC10");

            // Poll /validar until cupones-fraud-group persists fraud block -> HTTP 429
            ResponseEntity<ValidarCuponResponse> blockedResp = null;
            deadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < deadline) {
                ResponseEntity<ValidarCuponResponse> resp = restTemplate.postForEntity(
                        "/api/v1/cupones/validar",
                        new ValidarCuponRequest("DUOC10", new BigDecimal("20000"), fraudClient),
                        ValidarCuponResponse.class
                );
                if (resp.getStatusCode() == HttpStatus.TOO_MANY_REQUESTS) {
                    blockedResp = resp;
                    break;
                }
                Thread.sleep(200);
            }
            assertThat(blockedResp).isNotNull();
            assertThat(blockedResp.getBody().bloqueadoFraude()).isTrue();

            // Admin unlocks fraud block -> coupon validates again
            restTemplate.delete("/api/v1/cupones/bloqueos/" + fraudClient);
            ResponseEntity<ValidarCuponResponse> unblockedResp = restTemplate.postForEntity(
                    "/api/v1/cupones/validar",
                    new ValidarCuponRequest("DUOC10", new BigDecimal("20000"), fraudClient),
                    ValidarCuponResponse.class
            );
            assertThat(unblockedResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(unblockedResp.getBody().valido()).isTrue();
        } finally {
            dltConsumer.close();
        }
    }

    @Test
    void shouldHandleRabbitOrderRedemptionIdempotentlyAndPreserveOrdersWithoutCoupon() {
        long countBefore = redencionRepository.count();

        // 1. Unidad 2 order without coupon must be ignored cleanly
        rabbitListener.procesarRedencionOrden(new OrdenCreadaEvent(
                9001L, "ana", "ana@duoc.cl", new BigDecimal("50000"), "PENDIENTE",
                List.of(), LocalDateTime.now(), null, null
        ));
        assertThat(redencionRepository.count()).isEqualTo(countBefore);

        // 2. Order with BIENVENIDO15 increments uses once even on duplicate delivery
        int usesBefore = cuponRepository.findByCodigoIgnoreCase("BIENVENIDO15").orElseThrow().getUsosActuales();
        OrdenCreadaEvent withCoupon = new OrdenCreadaEvent(
                9002L, "ana", "ana@duoc.cl", new BigDecimal("25500"), "PENDIENTE_WEBPAY",
                List.of(), LocalDateTime.now(), "BIENVENIDO15", new BigDecimal("4500")
        );
        rabbitListener.procesarRedencionOrden(withCoupon);
        rabbitListener.procesarRedencionOrden(withCoupon);

        int usesAfter = cuponRepository.findByCodigoIgnoreCase("BIENVENIDO15").orElseThrow().getUsosActuales();
        assertThat(usesAfter).isEqualTo(usesBefore + 1);
        assertThat(redencionRepository.existsByOrderIdAndCodigoCuponIgnoreCase(9002L, "BIENVENIDO15")).isTrue();

        // 3. Invalid coupon throws IllegalArgumentException so RabbitMQ routes to coupon-redemptions.dlq
        assertThatThrownBy(() -> rabbitListener.procesarRedencionOrden(new OrdenCreadaEvent(
                9003L, "ana", "ana@duoc.cl", new BigDecimal("10000"), "PENDIENTE",
                List.of(), LocalDateTime.now(), "NO_EXISTE_999", new BigDecimal("1000")
        ))).isInstanceOf(IllegalArgumentException.class);
    }
}
