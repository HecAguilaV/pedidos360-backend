package com.pedidos360.service;

import com.pedidos360.domain.AlertaFraude;
import com.pedidos360.domain.EstadoPagoCliente;
import com.pedidos360.event.FraudAlertEvent;
import com.pedidos360.event.IntentoPagoEvent;
import com.pedidos360.repository.AlertaFraudeRepository;
import com.pedidos360.repository.EstadoPagoClienteRepository;
import com.pedidos360.service.AntifraudVelocityService.AntifraudDecision;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class AntifraudVelocityServiceTest {

    @Mock
    private EstadoPagoClienteRepository estadoRepository;

    @Mock
    private AlertaFraudeRepository alertaRepository;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private final Map<String, EstadoPagoCliente> store = new HashMap<>();
    private MutableClock clock;
    private AntifraudVelocityService service;

    @BeforeEach
    void setUp() {
        store.clear();
        clock = new MutableClock(Instant.parse("2026-11-24T12:00:00Z"));
        lenient().when(estadoRepository.findById(any())).thenAnswer(inv -> Optional.ofNullable(store.get(inv.getArgument(0))));
        lenient().when(estadoRepository.save(any(EstadoPagoCliente.class))).thenAnswer(inv -> {
            EstadoPagoCliente entity = inv.getArgument(0);
            store.put(entity.getIdClave(), entity);
            return entity;
        });
        lenient().when(alertaRepository.save(any(AlertaFraude.class))).thenAnswer(inv -> inv.getArgument(0));
        service = new AntifraudVelocityService(estadoRepository, alertaRepository, kafkaTemplate, clock);
    }

    @Test
    void shouldAllowFirstThreeAttemptsAndBlockFourthWithinTenSeconds() {
        String card = "4051 8856 0044 6623";

        AntifraudDecision d1 = service.checkAndRecordAttempt("cliente@duoc.cl", card, 10L, new BigDecimal("50000"), "WEBPAY_PLUS");
        clock.advanceSeconds(2);
        AntifraudDecision d2 = service.checkAndRecordAttempt("cliente@duoc.cl", card, 10L, new BigDecimal("50000"), "WEBPAY_PLUS");
        clock.advanceSeconds(2);
        AntifraudDecision d3 = service.checkAndRecordAttempt("cliente@duoc.cl", card, 10L, new BigDecimal("50000"), "WEBPAY_PLUS");
        clock.advanceSeconds(2);
        AntifraudDecision d4 = service.checkAndRecordAttempt("cliente@duoc.cl", card, 10L, new BigDecimal("50000"), "WEBPAY_PLUS");

        assertThat(d1.blocked()).isFalse();
        assertThat(d2.blocked()).isFalse();
        assertThat(d3.blocked()).isFalse();
        assertThat(d3.attemptCount()).isEqualTo(3);

        assertThat(d4.blocked()).isTrue();
        assertThat(d4.attemptCount()).isEqualTo(4);
        assertThat(d4.cardMasked()).isEqualTo("4051 **** **** 6623");
        assertThat(d4.blockedUntil()).isNotNull();

        verify(kafkaTemplate, times(4)).send(eq("payment-attempts"), eq(d4.entityKey()), any(IntentoPagoEvent.class));
        ArgumentCaptor<FraudAlertEvent> alertCaptor = ArgumentCaptor.forClass(FraudAlertEvent.class);
        verify(kafkaTemplate, times(1)).send(eq("fraud-alerts"), eq("cliente@duoc.cl"), alertCaptor.capture());
        assertThat(alertCaptor.getValue().attemptCount()).isEqualTo(4);
        assertThat(alertCaptor.getValue().windowSeconds()).isEqualTo(10L);
        verify(alertaRepository, times(1)).save(any(AlertaFraude.class));

        // 5th attempt while still within 30-min block remains blocked
        clock.advanceSeconds(60);
        AntifraudDecision d5 = service.checkAndRecordAttempt("cliente@duoc.cl", card, 11L, new BigDecimal("50000"), "WEBPAY_PLUS");
        assertThat(d5.blocked()).isTrue();

        // After 31 minutes, block expires automatically
        clock.advanceSeconds(31 * 60);
        AntifraudDecision d6 = service.checkAndRecordAttempt("cliente@duoc.cl", card, 12L, new BigDecimal("50000"), "WEBPAY_PLUS");
        assertThat(d6.blocked()).isFalse();
        assertThat(d6.attemptCount()).isEqualTo(1);
    }

    @Test
    void shouldNotBlockWhenAttemptsAreSpacedBeyondTenSeconds() {
        String card = "5186 0595 5959 0568";

        for (int i = 0; i < 5; i++) {
            AntifraudDecision decision = service.checkAndRecordAttempt("cliente2@duoc.cl", card, 20L + i, new BigDecimal("10000"), "WEBPAY_PLUS");
            assertThat(decision.blocked()).isFalse();
            clock.advanceSeconds(11);
        }
        verify(alertaRepository, never()).save(any());
    }

    @Test
    void shouldDetectFraudFromExternalKafkaEventsAndRejectInvalidPayload() {
        long baseTs = clock.instant().toEpochMilli();
        for (int i = 1; i <= 4; i++) {
            IntentoPagoEvent external = new IntentoPagoEvent(
                    "ext-evt-" + i,
                    "CARD-external123",
                    "external@duoc.cl",
                    "3700 **** **** 2032",
                    30L,
                    new BigDecimal("99000"),
                    "KAFKA_UI",
                    baseTs + (i * 1000L)
            );
            AntifraudDecision decision = service.evaluateFromKafka(external);
            if (i < 4) {
                assertThat(decision.blocked()).isFalse();
            } else {
                assertThat(decision.blocked()).isTrue();
            }
        }
        verify(alertaRepository, times(1)).save(any(AlertaFraude.class));

        IntentoPagoEvent invalid = new IntentoPagoEvent("bad-1", "", "", null, null, null, "KAFKA_UI", baseTs);
        assertThatThrownBy(() -> service.evaluateFromKafka(invalid))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldRehydrateActiveWindowFromDatabaseAfterServiceRestartAndRespectExact10sBoundary() {
        String card = "4051 1111 2222 3333";

        // 3 attempts before simulated container restart (saved into `store` backing `estadoRepository`)
        service.checkAndRecordAttempt("u@duoc.cl", card, 1L, new BigDecimal("1000"), "WEBPAY_PLUS");
        clock.advanceSeconds(2);
        service.checkAndRecordAttempt("u@duoc.cl", card, 2L, new BigDecimal("1000"), "WEBPAY_PLUS");
        clock.advanceSeconds(2);
        AntifraudDecision third = service.checkAndRecordAttempt("u@duoc.cl", card, 3L, new BigDecimal("1000"), "WEBPAY_PLUS");
        assertThat(third.blocked()).isFalse();

        // Simulate JVM/container restart (fresh AntifraudVelocityService with empty in-memory attemptWindows, same DB)
        AntifraudVelocityService restartedService = new AntifraudVelocityService(estadoRepository, alertaRepository, kafkaTemplate, clock);
        clock.advanceSeconds(3);
        AntifraudDecision fourthAfterRestart = restartedService.checkAndRecordAttempt("u@duoc.cl", card, 4L, new BigDecimal("1000"), "WEBPAY_PLUS");
        assertThat(fourthAfterRestart.blocked()).isTrue();
        assertThat(fourthAfterRestart.attemptCount()).isEqualTo(4);

        // Exact boundary check on a second card: 3 attempts at t=0, then 4th at t=11s -> first 3 evicted, allowed!
        String boundaryCard = "4051 9999 8888 7777";
        restartedService.checkAndRecordAttempt("u@duoc.cl", boundaryCard, 10L, new BigDecimal("1000"), "WEBPAY_PLUS");
        restartedService.checkAndRecordAttempt("u@duoc.cl", boundaryCard, 11L, new BigDecimal("1000"), "WEBPAY_PLUS");
        restartedService.checkAndRecordAttempt("u@duoc.cl", boundaryCard, 12L, new BigDecimal("1000"), "WEBPAY_PLUS");
        clock.advanceSeconds(11);
        AntifraudDecision afterWindow = restartedService.checkAndRecordAttempt("u@duoc.cl", boundaryCard, 13L, new BigDecimal("1000"), "WEBPAY_PLUS");
        assertThat(afterWindow.blocked()).isFalse();
        assertThat(afterWindow.attemptCount()).isEqualTo(1);
    }

    private static final class MutableClock extends Clock {
        private Instant current;

        private MutableClock(Instant initial) {
            this.current = initial;
        }

        void advanceSeconds(long seconds) {
            this.current = this.current.plusSeconds(seconds);
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }
}
