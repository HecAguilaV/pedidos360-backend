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
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

@Service
public class WebpayPaymentService {

    private static final Logger log = LoggerFactory.getLogger(WebpayPaymentService.class);

    private final WebpayGatewayClient webpayGatewayClient;
    private final AntifraudVelocityService antifraudService;
    private final PagoRepository pagoRepository;
    private final RabbitTemplate rabbitTemplate;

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

    @Transactional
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

        WebpayCreateResult createResult = webpayGatewayClient.createTransaction(
                buyOrder, sessionId, amount.doubleValue(), returnUrl
        );

        Pago pago = pagoRepository.findByOrderId(orderId).orElseGet(Pago::new);
        pago.setOrderId(orderId);
        pago.setTransaccionId(createResult.token());
        pago.setCliente(sessionId);
        pago.setMonto(amount);
        pago.setMoneda("CLP");
        pago.setMetodoPago("WEBPAY_PLUS");
        pago.setEstado("PENDIENTE_WEBPAY");
        pago.setCodigoAutorizacion(buyOrder);
        pago.setFechaPago(LocalDateTime.now());
        pagoRepository.save(pago);

        log.info("[WEBPAY] Transaccion iniciada buyOrder={} orderId={} amount={} CLP", buyOrder, orderId, amount);
        return WebpayInitOutcome.created(createResult.url(), createResult.token(), buyOrder, sessionId, decision);
    }

    @Transactional
    public WebpayCommitOutcome confirmarPago(String tokenWs) throws Exception {
        WebpayCommitResult commit = webpayGatewayClient.commitTransaction(tokenWs);
        boolean approved = "AUTHORIZED".equalsIgnoreCase(commit.status()) && commit.responseCode() == 0;

        Optional<Pago> pagoOpt = pagoRepository.findByTransaccionId(tokenWs);
        Long orderId = pagoOpt.map(Pago::getOrderId).orElseGet(() -> extractOrderIdFromBuyOrder(commit.buyOrder()));

        Pago pago = pagoOpt.orElseGet(() -> {
            Pago created = new Pago();
            created.setOrderId(orderId != null ? orderId : 0L);
            created.setTransaccionId(tokenWs);
            created.setCliente(commit.sessionId() != null ? commit.sessionId() : "cliente-webpay");
            created.setMonto(BigDecimal.valueOf(commit.amount()));
            created.setMoneda("CLP");
            created.setMetodoPago("WEBPAY_PLUS");
            return created;
        });

        pago.setEstado(approved ? "APROBADO" : "RECHAZADO");
        pago.setCodigoAutorizacion(commit.authorizationCode() != null ? commit.authorizationCode() : "REJECTED");
        pago.setFechaPago(LocalDateTime.now());
        Pago saved = pagoRepository.save(pago);

        if (approved) {
            antifraudService.resetOnSuccessfulPayment(saved.getCliente(), null);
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
            rabbitTemplate.convertAndSend(paymentsDirectExchange, paymentProcessedRoutingKey, event);
            log.info("[WEBPAY -> RABBITMQ P2P] Publicado '{}' estado={} para Orden #{}",
                    paymentProcessedRoutingKey, saved.getEstado(), saved.getOrderId());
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
            String url,
            String token,
            String buyOrder,
            String sessionId,
            AntifraudDecision antifraudDecision
    ) {
        public static WebpayInitOutcome blocked(AntifraudDecision decision) {
            return new WebpayInitOutcome(true, null, null, null, null, decision);
        }

        public static WebpayInitOutcome created(
                String url,
                String token,
                String buyOrder,
                String sessionId,
                AntifraudDecision decision) {
            return new WebpayInitOutcome(false, url, token, buyOrder, sessionId, decision);
        }
    }

    public record WebpayCommitOutcome(
            boolean approved,
            Pago pago,
            WebpayCommitResult commitResult
    ) {
    }
}
