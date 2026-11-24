package com.pedidos360.service;

import com.pedidos360.domain.AlertaFraude;
import com.pedidos360.domain.EstadoPagoCliente;
import com.pedidos360.event.FraudAlertEvent;
import com.pedidos360.event.IntentoPagoEvent;
import com.pedidos360.repository.AlertaFraudeRepository;
import com.pedidos360.repository.EstadoPagoClienteRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

@Service
public class AntifraudVelocityService {

    private static final Logger log = LoggerFactory.getLogger(AntifraudVelocityService.class);

    private final EstadoPagoClienteRepository estadoRepository;
    private final AlertaFraudeRepository alertaRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Clock clock;

    private final ConcurrentHashMap<String, Deque<Instant>> attemptWindows = new ConcurrentHashMap<>();
    private final Set<String> processedEventIds = ConcurrentHashMap.newKeySet();

    @Value("${pedidos360.kafka.topics.payment-attempts:payment-attempts}")
    private String paymentAttemptsTopic = "payment-attempts";

    @Value("${pedidos360.kafka.topics.fraud-alerts:fraud-alerts}")
    private String fraudAlertsTopic = "fraud-alerts";

    @Value("${antifraud.max-attempts:3}")
    private int maxAttempts = 3;

    @Value("${antifraud.window-seconds:10}")
    private long windowSeconds = 10;

    @Value("${antifraud.block-minutes:30}")
    private long blockMinutes = 30;

    @Autowired
    public AntifraudVelocityService(
            EstadoPagoClienteRepository estadoRepository,
            AlertaFraudeRepository alertaRepository,
            KafkaTemplate<String, Object> kafkaTemplate) {
        this(estadoRepository, alertaRepository, kafkaTemplate, Clock.systemDefaultZone());
    }

    public AntifraudVelocityService(
            EstadoPagoClienteRepository estadoRepository,
            AlertaFraudeRepository alertaRepository,
            KafkaTemplate<String, Object> kafkaTemplate,
            Clock clock) {
        this.estadoRepository = estadoRepository;
        this.alertaRepository = alertaRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.clock = clock;
    }

    public AntifraudDecision checkAndRecordAttempt(
            String clientId,
            String cardNumber,
            Long orderId,
            BigDecimal amount,
            String source) {
        String normalizedClient = (clientId != null && !clientId.isBlank()) ? clientId.trim() : "anonimo";
        String cardMasked = maskCard(cardNumber);
        String entityKey = buildEntityKey(normalizedClient, cardNumber);
        String eventId = UUID.randomUUID().toString();
        Instant nowInstant = clock.instant();

        // Register eventId first so Kafka listener does not double-count the same HTTP attempt
        processedEventIds.add(eventId);
        trimProcessedCacheIfNeeded();

        // Always emit attempt to Kafka topic 'payment-attempts' partitioned by entityKey
        publishPaymentAttempt(new IntentoPagoEvent(
                eventId,
                entityKey,
                normalizedClient,
                cardMasked,
                orderId,
                amount,
                source,
                nowInstant.toEpochMilli()
        ));

        return evaluateAttempt(entityKey, normalizedClient, cardMasked, nowInstant);
    }

    public AntifraudDecision evaluateFromKafka(IntentoPagoEvent event) {
        if (event == null || isBlank(event.entityKey()) && isBlank(event.clientId())) {
            throw new IllegalArgumentException("IntentoPagoEvent invalido: entityKey o clientId es requerido");
        }
        if (event.eventId() != null && !event.eventId().isBlank() && !processedEventIds.add(event.eventId())) {
            log.debug("[ANTIFRAUDE KAFKA] Evento {} ya evaluado sincronicamente, omitiendo duplicado.", event.eventId());
            return AntifraudDecision.allowed(event.entityKey(), event.cardMasked(), 0);
        }
        trimProcessedCacheIfNeeded();

        String clientId = !isBlank(event.clientId()) ? event.clientId().trim() : event.entityKey().trim();
        String entityKey = !isBlank(event.entityKey()) ? event.entityKey().trim() : buildEntityKey(clientId, null);
        String cardMasked = !isBlank(event.cardMasked()) ? event.cardMasked().trim() : "N/A";
        Instant eventInstant = event.timestamp() != null ? Instant.ofEpochMilli(event.timestamp()) : clock.instant();

        return evaluateAttempt(entityKey, clientId, cardMasked, eventInstant);
    }

    private synchronized AntifraudDecision evaluateAttempt(
            String entityKey,
            String clientId,
            String cardMasked,
            Instant nowInstant) {
        LocalDateTime now = LocalDateTime.ofInstant(nowInstant, clock.getZone());

        EstadoPagoCliente estado = estadoRepository.findById(entityKey)
                .orElseGet(() -> new EstadoPagoCliente(entityKey, clientId, cardMasked, now));

        if (estado.isBloqueado()) {
            if (estado.getBloqueadoHasta() != null && now.isBefore(estado.getBloqueadoHasta())) {
                return AntifraudDecision.blocked(
                        entityKey,
                        cardMasked,
                        estado.getCantidadIntentos(),
                        estado.getBloqueadoHasta(),
                        "Tarjeta/cliente bloqueado preventivamente por actividad inusual (> "
                                + maxAttempts + " intentos en " + windowSeconds + "s). Reintenta despues de "
                                + estado.getBloqueadoHasta()
                );
            }
            // Block expired: reset window and unblock
            estado.setBloqueado(false);
            estado.setBloqueadoHasta(null);
            estado.setCantidadIntentos(0);
            attemptWindows.remove(entityKey);
        }

        Deque<Instant> window = attemptWindows.computeIfAbsent(entityKey, k -> {
            Deque<Instant> hydrated = new ConcurrentLinkedDeque<>();
            if (estado.getCantidadIntentos() > 0 && estado.getActualizadoEn() != null) {
                Instant lastPersisted = estado.getActualizadoEn().atZone(clock.getZone()).toInstant();
                if (!lastPersisted.isBefore(nowInstant.minusSeconds(windowSeconds))) {
                    for (int i = 0; i < estado.getCantidadIntentos(); i++) {
                        hydrated.addLast(lastPersisted);
                    }
                }
            }
            return hydrated;
        });
        Instant cutoff = nowInstant.minusSeconds(windowSeconds);
        while (!window.isEmpty() && window.peekFirst().isBefore(cutoff)) {
            window.pollFirst();
        }
        window.addLast(nowInstant);

        int attemptsInWindow = window.size();
        estado.setIdCliente(clientId);
        estado.setTarjetaEnmascarada(cardMasked);
        estado.setCantidadIntentos(attemptsInWindow);
        estado.setActualizadoEn(now);

        if (attemptsInWindow > maxAttempts) {
            LocalDateTime blockedUntil = now.plusMinutes(blockMinutes);
            estado.setBloqueado(true);
            estado.setBloqueadoHasta(blockedUntil);
            estadoRepository.save(estado);

            String reason = String.format(
                    "ALERTA ANTIFRAUDE: %d intentos con %s en ventana de %ds (limite: %d). Bloqueado %d min.",
                    attemptsInWindow, cardMasked, windowSeconds, maxAttempts, blockMinutes
            );
            log.warn("[ANTIFRAUDE] {}", reason);

            alertaRepository.save(new AlertaFraude(
                    entityKey,
                    clientId,
                    cardMasked,
                    attemptsInWindow,
                    windowSeconds,
                    reason,
                    now
            ));

            publishFraudAlert(new FraudAlertEvent(
                    clientId,
                    cardMasked,
                    attemptsInWindow,
                    windowSeconds,
                    reason,
                    nowInstant.toEpochMilli()
            ));

            return AntifraudDecision.blocked(entityKey, cardMasked, attemptsInWindow, blockedUntil, reason);
        }

        estadoRepository.save(estado);
        return AntifraudDecision.allowed(entityKey, cardMasked, attemptsInWindow);
    }

    public synchronized void resetOnSuccessfulPayment(String clientId, String cardNumber) {
        resetByEntityKey(buildEntityKey(clientId, cardNumber));
    }

    public synchronized void resetByEntityKey(String entityKey) {
        if (entityKey == null || entityKey.isBlank()) {
            return;
        }
        attemptWindows.remove(entityKey);
        estadoRepository.findById(entityKey).ifPresent(estado -> {
            estado.setCantidadIntentos(0);
            estado.setBloqueado(false);
            estado.setBloqueadoHasta(null);
            estado.setActualizadoEn(LocalDateTime.now(clock));
            estadoRepository.save(estado);
        });
    }

    public synchronized boolean unblock(String entityKey) {
        attemptWindows.remove(entityKey);
        return estadoRepository.findById(entityKey).map(estado -> {
            estado.setCantidadIntentos(0);
            estado.setBloqueado(false);
            estado.setBloqueadoHasta(null);
            estado.setActualizadoEn(LocalDateTime.now(clock));
            estadoRepository.save(estado);
            return true;
        }).orElse(false);
    }

    public List<AlertaFraude> listRecentAlerts() {
        return alertaRepository.findTop50ByOrderByCreadoEnDesc();
    }

    public List<EstadoPagoCliente> listStates() {
        return estadoRepository.findAll();
    }

    private void publishPaymentAttempt(IntentoPagoEvent event) {
        try {
            kafkaTemplate.send(paymentAttemptsTopic, event.entityKey(), event);
        } catch (Exception ex) {
            log.warn("[KAFKA] No se pudo publicar intento en '{}': {}", paymentAttemptsTopic, ex.getMessage());
        }
    }

    private void publishFraudAlert(FraudAlertEvent alert) {
        try {
            kafkaTemplate.send(fraudAlertsTopic, alert.clientId(), alert);
        } catch (Exception ex) {
            log.warn("[KAFKA] No se pudo publicar alerta en '{}': {}", fraudAlertsTopic, ex.getMessage());
        }
    }

    private void trimProcessedCacheIfNeeded() {
        if (processedEventIds.size() > 20_000) {
            processedEventIds.clear();
        }
    }

    public static String buildEntityKey(String clientId, String cardNumber) {
        if (cardNumber != null && !cardNumber.isBlank()) {
            String digits = cardNumber.replaceAll("\\D", "");
            if (digits.length() >= 4) {
                return "CARD-" + shortHash(digits);
            }
        }
        String normalized = (clientId != null && !clientId.isBlank()) ? clientId.trim().toLowerCase() : "anonimo";
        return "CLIENT-" + normalized;
    }

    public static String maskCard(String cardNumber) {
        if (cardNumber == null || cardNumber.isBlank()) {
            return "TARJETA-WEBPAY";
        }
        String digits = cardNumber.replaceAll("\\D", "");
        if (digits.length() < 8) {
            return "**** " + digits;
        }
        String first4 = digits.substring(0, 4);
        String last4 = digits.substring(digits.length() - 4);
        return first4 + " **** **** " + last4;
    }

    private static String shortHash(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest).substring(0, 16);
        } catch (Exception ex) {
            return Integer.toHexString(input.hashCode());
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    public record AntifraudDecision(
            boolean blocked,
            String entityKey,
            String cardMasked,
            int attemptCount,
            LocalDateTime blockedUntil,
            String message
    ) {
        public static AntifraudDecision allowed(String entityKey, String cardMasked, int attemptCount) {
            return new AntifraudDecision(false, entityKey, cardMasked, attemptCount, null, "OK");
        }

        public static AntifraudDecision blocked(
                String entityKey,
                String cardMasked,
                int attemptCount,
                LocalDateTime blockedUntil,
                String message) {
            return new AntifraudDecision(true, entityKey, cardMasked, attemptCount, blockedUntil, message);
        }
    }
}
