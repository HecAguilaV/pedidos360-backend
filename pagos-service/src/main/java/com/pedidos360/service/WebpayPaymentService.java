package com.pedidos360.service;

import com.pedidos360.domain.Pago;
import com.pedidos360.event.PagoProcesadoEvent;
import com.pedidos360.repository.PagoRepository;
import com.pedidos360.service.AntifraudVelocityService.AntifraudDecision;
import com.pedidos360.service.WebpayGatewayClient.WebpayCommitResult;
import com.pedidos360.service.WebpayGatewayClient.WebpayCreateResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class WebpayPaymentService {

    private static final Logger log = LoggerFactory.getLogger(WebpayPaymentService.class);

    private final WebpayGatewayClient webpayGatewayClient;
    private final AntifraudVelocityService antifraudService;
    private final PagoRepository pagoRepository;
    private final RabbitTemplate rabbitTemplate;
    private final ConcurrentHashMap<String, String> tokenEntityKeys = new ConcurrentHashMap<>();

    @Value("${webpay.return-url:http://localhost:8080/pedidos}")
    private String defaultReturnUrl = "http://localhost:8080/pedidos";

    @Value("${rabbitmq.exchange.payments-direct:payments.direct.exchange}")
    private String paymentsDirectExchange = "payments.direct.exchange";

    @Value("${rabbitmq.routing.payment-processed:pago.procesado}")
    private String paymentProcessedRoutingKey = "pago.procesado";

    public WebpayPaymentService(
            WebpayGatewayClient webpayGatewayClient,
            AntifraudVelocityService antifraudService,
            PagoRepository pagoRepository,
            RabbitTemplate rabbitTemplate) {
        this.webpayGatewayClient = webpayGatewayClient;
        this.antifraudService = antifraudService;
        this.pagoRepository = pagoRepository;
        this.rabbitTemplate = rabbitTemplate;
    }

    /**
     * Intentionally NOT @Transactional: antifraud audit persistence, external Transbank HTTP I/O,
     * and pending Pago persistence run independently so remote HTTP errors never roll back
     * antifraud records or hold DB connections open across network calls.
     */
    public WebpayInitOutcome iniciarPago(
            Long orderId,
            String clientId,
            BigDecimal amount,
            String cardNumber,
            String returnUrlOverride) throws Exception {
        AntifraudDecision decision = antifraudService.checkAndRecordAttempt(
                clientId, cardNumber, orderId, amount, "WEBPAY_PLUS"
        );
        if (decision.blocked()) {
            return WebpayInitOutcome.blocked(decision);
        }

        Optional<Pago> existingOpt = pagoRepository.findByOrderId(orderId);
        if (existingOpt.isPresent()
                && "APROBADO".equalsIgnoreCase(existingOpt.get().getEstado())
                && "WEBPAY_PLUS".equalsIgnoreCase(existingOpt.get().getMetodoPago())) {
            Pago paid = existingOpt.get();
            log.info("[WEBPAY] Orden #{} ya aprobada por Webpay (tx={}), evitando sobreescritura.", orderId, paid.getTransaccionId());
            return WebpayInitOutcome.alreadyPaid(paid, decision);
        }

        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 6).toUpperCase();
        String buyOrder = "P360-" + orderId + "-" + suffix;
        if (buyOrder.length() > 26) {
            buyOrder = buyOrder.substring(0, 26);
        }
        String sessionId = (clientId != null && !clientId.isBlank()) ? clientId.trim() : "guest-" + suffix;
        if (sessionId.length() > 60) {
            sessionId = sessionId.substring(0, 60);
        }
        String returnUrl = (returnUrlOverride != null && !returnUrlOverride.isBlank())
                ? returnUrlOverride.trim()
                : defaultReturnUrl;
        BigDecimal roundedClp = amount.setScale(0, RoundingMode.HALF_UP);

        WebpayCreateResult createResult = webpayGatewayClient.createTransaction(
                buyOrder, sessionId, roundedClp.doubleValue(), returnUrl
        );

        Pago pago = existingOpt.orElseGet(Pago::new);
        pago.setOrderId(orderId);
        pago.setTransaccionId(createResult.token());
        pago.setCliente(sessionId);
        pago.setMonto(roundedClp);
        pago.setMoneda("CLP");
        pago.setMetodoPago("WEBPAY_PLUS");
        pago.setEstado("PENDIENTE_WEBPAY");
        pago.setCodigoAutorizacion(buyOrder);
        pago.setFechaPago(LocalDateTime.now());
        pagoRepository.save(pago);

        if (tokenEntityKeys.size() > 10_000) {
            tokenEntityKeys.clear();
        }
        tokenEntityKeys.put(createResult.token(), decision.entityKey());

        log.info("[WEBPAY] Transaccion iniciada buyOrder={} orderId={} amount={} CLP", buyOrder, orderId, roundedClp);
        return WebpayInitOutcome.created(createResult.url(), createResult.token(), buyOrder, sessionId, decision);
    }

    /**
     * Idempotent commit: checks persisted state BEFORE calling one-shot Transbank tx.commit(token_ws),
     * commits the DB update outside any RabbitMQ-coupled transaction so an irreversible card charge
     * is never rolled back if RabbitMQ temporarily fails, and resets the exact card/client entityKey.
     */
    public WebpayCommitOutcome confirmarPago(String tokenWs) throws Exception {
        Optional<Pago> existingByToken = pagoRepository.findByTransaccionId(tokenWs);
        if (existingByToken.isPresent()) {
            Pago stored = existingByToken.get();
            if ("APROBADO".equalsIgnoreCase(stored.getEstado()) || "RECHAZADO".equalsIgnoreCase(stored.getEstado())) {
                boolean wasApproved = "APROBADO".equalsIgnoreCase(stored.getEstado());
                log.info("[WEBPAY] Commit idempotente para token={} estado={}", tokenWs, stored.getEstado());
                WebpayCommitResult cachedResult = new WebpayCommitResult(
                        wasApproved ? "AUTHORIZED" : "FAILED",
                        wasApproved ? 0 : -1,
                        stored.getCodigoAutorizacion(),
                        stored.getCliente(),
                        stored.getMonto() != null ? stored.getMonto().doubleValue() : 0.0,
                        stored.getCodigoAutorizacion(),
                        "",
                        "VN"
                );
                return new WebpayCommitOutcome(wasApproved, stored, cachedResult);
            }
        }

        WebpayCommitResult commit = webpayGatewayClient.commitTransaction(tokenWs);
        boolean approved = "AUTHORIZED".equalsIgnoreCase(commit.status()) && commit.responseCode() == 0;

        Long orderId = existingByToken.map(Pago::getOrderId)
                .orElseGet(() -> extractOrderIdFromBuyOrder(commit.buyOrder()));

        // Never insert a second Pago row for an existing order_id (prevents NonUniqueResultException)
        Pago pago = existingByToken
                .or(() -> orderId != null ? pagoRepository.findByOrderId(orderId) : Optional.empty())
                .orElseGet(() -> {
                    Pago created = new Pago();
                    created.setOrderId(orderId != null ? orderId : 0L);
                    created.setCliente(commit.sessionId() != null ? commit.sessionId() : "cliente-webpay");
                    created.setMoneda("CLP");
                    created.setMetodoPago("WEBPAY_PLUS");
                    return created;
                });

        pago.setTransaccionId(tokenWs);
        BigDecimal resolvedAmount = commit.amount() > 0
                ? BigDecimal.valueOf(commit.amount()).setScale(0, RoundingMode.HALF_UP)
                : (pago.getMonto() != null && pago.getMonto().compareTo(BigDecimal.ZERO) > 0
                        ? pago.getMonto()
                        : BigDecimal.ONE);
        pago.setMonto(resolvedAmount);
        pago.setMoneda("CLP");
        pago.setMetodoPago("WEBPAY_PLUS");
        pago.setEstado(approved ? "APROBADO" : "RECHAZADO");
        pago.setCodigoAutorizacion(
                commit.authorizationCode() != null && !commit.authorizationCode().isBlank()
                        ? commit.authorizationCode()
                        : (approved ? "AUTHORIZED" : "REJECTED")
        );
        pago.setFechaPago(LocalDateTime.now());
        Pago saved = pagoRepository.save(pago);

        String trackedKey = tokenEntityKeys.remove(tokenWs);
        if (approved) {
            if (trackedKey != null && !trackedKey.isBlank()) {
                antifraudService.resetByEntityKey(trackedKey);
            } else {
                antifraudService.resetOnSuccessfulPayment(saved.getCliente(), null);
            }
        }

        if (saved.getOrderId() != null && saved.getOrderId() > 0) {
            PagoProcesadoEvent event = new PagoProcesadoEvent(
                    saved.getId(),
                    saved.getOrderId(),
                    saved.getTransaccionId(),
                    saved.getCliente(),
                    saved.getMonto(),
                    saved.getEstado(),
                    saved.getCodigoAutorizacion(),
                    saved.getFechaPago()
            );
            try {
                rabbitTemplate.convertAndSend(paymentsDirectExchange, paymentProcessedRoutingKey, event);
                log.info("[WEBPAY -> RABBITMQ P2P] Publicado '{}' estado={} para Orden #{}",
                        paymentProcessedRoutingKey, saved.getEstado(), saved.getOrderId());
            } catch (Exception ex) {
                log.error("[WEBPAY -> RABBITMQ P2P] Pago ya persistido en BD (tx={}), pero fallo publicacion RabbitMQ: {}",
                        tokenWs, ex.getMessage(), ex);
            }
        }

        return new WebpayCommitOutcome(approved, saved, commit);
    }

    static Long extractOrderIdFromBuyOrder(String buyOrder) {
        if (buyOrder == null || !buyOrder.startsWith("P360-")) {
            return null;
        }
        String[] parts = buyOrder.split("-");
        if (parts.length >= 2) {
            try {
                return Long.parseLong(parts[1]);
            } catch (NumberFormatException ignored) {
            }
        }
        return null;
    }

    public record WebpayInitOutcome(
            boolean blocked,
            boolean alreadyPaid,
            String url,
            String token,
            String buyOrder,
            String sessionId,
            AntifraudDecision antifraudDecision
    ) {
        public static WebpayInitOutcome blocked(AntifraudDecision decision) {
            return new WebpayInitOutcome(true, false, null, null, null, null, decision);
        }

        public static WebpayInitOutcome alreadyPaid(Pago pago, AntifraudDecision decision) {
            return new WebpayInitOutcome(false, true, null, pago.getTransaccionId(), pago.getCodigoAutorizacion(), pago.getCliente(), decision);
        }

        public static WebpayInitOutcome created(
                String url,
                String token,
                String buyOrder,
                String sessionId,
                AntifraudDecision decision) {
            return new WebpayInitOutcome(false, false, url, token, buyOrder, sessionId, decision);
        }
    }

    public record WebpayCommitOutcome(
            boolean approved,
            Pago pago,
            WebpayCommitResult commitResult
    ) {
    }
}
