package com.pedidos360.controller;

import com.pedidos360.service.AntifraudVelocityService;
import com.pedidos360.service.AntifraudVelocityService.AntifraudDecision;
import com.pedidos360.service.WebpayPaymentService;
import com.pedidos360.service.WebpayPaymentService.WebpayCommitOutcome;
import com.pedidos360.service.WebpayPaymentService.WebpayInitOutcome;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/pagos")
public class WebpayController {

    private static final Logger log = LoggerFactory.getLogger(WebpayController.class);

    private final WebpayPaymentService webpayPaymentService;
    private final AntifraudVelocityService antifraudService;

    public WebpayController(
            WebpayPaymentService webpayPaymentService,
            AntifraudVelocityService antifraudService) {
        this.webpayPaymentService = webpayPaymentService;
        this.antifraudService = antifraudService;
    }

    @PostMapping("/webpay/iniciar")
    public ResponseEntity<?> iniciarWebpay(@Valid @RequestBody WebpayInitRequest request) {
        try {
            WebpayInitOutcome outcome = webpayPaymentService.iniciarPago(
                    request.orderId(),
                    request.clientId(),
                    request.amount(),
                    request.cardNumber(),
                    request.returnUrl()
            );
            if (outcome.blocked()) {
                return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                        .body(buildBlockedBody(outcome.antifraudDecision()));
            }
            if (outcome.alreadyPaid()) {
                return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of(
                        "status", "ALREADY_PAID",
                        "message", "La orden #" + request.orderId() + " ya fue pagada y aprobada por Webpay Plus",
                        "orderId", request.orderId(),
                        "token", outcome.token() != null ? outcome.token() : ""
                ));
            }
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", "INITIATED");
            body.put("url", outcome.url());
            body.put("token", outcome.token());
            body.put("buyOrder", outcome.buyOrder());
            body.put("sessionId", outcome.sessionId());
            body.put("orderId", request.orderId());
            body.put("amount", request.amount());
            body.put("cardMasked", outcome.antifraudDecision().cardMasked());
            body.put("attemptsInWindow", outcome.antifraudDecision().attemptCount());
            return ResponseEntity.ok(body);
        } catch (Exception ex) {
            log.error("[WEBPAY] Error al iniciar transaccion para orden #{}: {}", request.orderId(), ex.getMessage(), ex);
            return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of(
                    "error", "WEBPAY_INIT_ERROR",
                    "message", "No se pudo iniciar la transaccion con Transbank Webpay Plus",
                    "details", safeMessage(ex)
            ));
        }
    }

    @PostMapping("/webpay/commit")
    public ResponseEntity<?> confirmarWebpay(
            @RequestParam(name = "token_ws", required = false) String tokenParam,
            @RequestBody(required = false) Map<String, String> bodyPayload) {
        String tokenWs = tokenParam;
        if ((tokenWs == null || tokenWs.isBlank()) && bodyPayload != null) {
            tokenWs = bodyPayload.getOrDefault("token_ws", bodyPayload.get("token"));
        }
        if (tokenWs == null || tokenWs.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "MISSING_TOKEN_WS",
                    "message", "El parametro token_ws es obligatorio para confirmar el pago"
            ));
        }

        try {
            WebpayCommitOutcome outcome = webpayPaymentService.confirmarPago(tokenWs.trim());
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("approved", outcome.approved());
            resp.put("status", outcome.commitResult().status());
            resp.put("responseCode", outcome.commitResult().responseCode());
            resp.put("buyOrder", outcome.commitResult().buyOrder());
            resp.put("amount", outcome.commitResult().amount());
            resp.put("authorizationCode", outcome.commitResult().authorizationCode());
            resp.put("cardNumber", outcome.commitResult().cardNumber());
            resp.put("paymentTypeCode", outcome.commitResult().paymentTypeCode());
            resp.put("orderId", outcome.pago().getOrderId());
            resp.put("pagoId", outcome.pago().getId());
            resp.put("pagoEstado", outcome.pago().getEstado());

            return outcome.approved()
                    ? ResponseEntity.ok(resp)
                    : ResponseEntity.status(HttpStatus.BAD_REQUEST).body(resp);
        } catch (Exception ex) {
            log.error("[WEBPAY] Error al confirmar token_ws: {}", ex.getMessage(), ex);
            return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of(
                    "error", "WEBPAY_COMMIT_ERROR",
                    "message", "No se pudo confirmar la transaccion con Transbank Webpay Plus",
                    "details", safeMessage(ex)
            ));
        }
    }

    @PostMapping("/antifraude/validar")
    public ResponseEntity<?> validarIntentoAntifraude(@Valid @RequestBody AntifraudCheckRequest request) {
        AntifraudDecision decision = antifraudService.checkAndRecordAttempt(
                request.clientId(),
                request.cardNumber(),
                request.orderId(),
                request.amount() != null ? request.amount() : BigDecimal.ZERO,
                "ANTIFRAUD_CHECK"
        );
        if (decision.blocked()) {
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).body(buildBlockedBody(decision));
        }
        return ResponseEntity.ok(Map.of(
                "blocked", false,
                "status", "ALLOWED",
                "entityKey", decision.entityKey(),
                "cardMasked", decision.cardMasked(),
                "attemptsInWindow", decision.attemptCount()
        ));
    }

    @GetMapping("/antifraude/alertas")
    public ResponseEntity<?> listarAlertasFraude() {
        return ResponseEntity.ok(antifraudService.listRecentAlerts());
    }

    @GetMapping("/antifraude/estados")
    public ResponseEntity<?> listarEstadosAntifraude() {
        return ResponseEntity.ok(antifraudService.listStates());
    }

    @PostMapping("/antifraude/desbloquear/{entityKey}")
    public ResponseEntity<?> desbloquearEntidad(@PathVariable("entityKey") String entityKey) {
        boolean unblocked = antifraudService.unblock(entityKey.trim());
        return ResponseEntity.ok(Map.of(
                "entityKey", entityKey.trim(),
                "unblocked", unblocked
        ));
    }

    private static Map<String, Object> buildBlockedBody(AntifraudDecision decision) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", "BLOQUEADO_ANTIFRAUDE");
        body.put("blocked", true);
        body.put("message", decision.message());
        body.put("entityKey", decision.entityKey());
        body.put("cardMasked", decision.cardMasked());
        body.put("attemptCount", decision.attemptCount());
        body.put("blockedUntil", decision.blockedUntil() != null ? decision.blockedUntil().toString() : "");
        return body;
    }

    private static String safeMessage(Exception ex) {
        return (ex.getMessage() != null && !ex.getMessage().isBlank())
                ? ex.getMessage()
                : ex.getClass().getSimpleName();
    }

    public record WebpayInitRequest(
            @NotNull(message = "El orderId es obligatorio") Long orderId,
            @NotBlank(message = "El clientId es obligatorio") String clientId,
            @NotNull(message = "El monto es obligatorio") @DecimalMin("1") BigDecimal amount,
            String cardNumber,
            String returnUrl
    ) {
    }

    public record AntifraudCheckRequest(
            @NotBlank(message = "El clientId es obligatorio") String clientId,
            @NotBlank(message = "El numero de tarjeta es obligatorio") String cardNumber,
            Long orderId,
            BigDecimal amount
    ) {
    }
}
