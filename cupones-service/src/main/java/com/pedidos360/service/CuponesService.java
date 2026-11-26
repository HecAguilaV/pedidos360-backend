package com.pedidos360.service;

import com.pedidos360.controller.dto.CuponRequest;
import com.pedidos360.controller.dto.ValidarCuponRequest;
import com.pedidos360.controller.dto.ValidarCuponResponse;
import com.pedidos360.domain.Cupon;
import com.pedidos360.domain.CuponBloqueoFraude;
import com.pedidos360.domain.RedencionCupon;
import com.pedidos360.domain.TipoDescuento;
import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.repository.CuponBloqueoFraudeRepository;
import com.pedidos360.repository.CuponRepository;
import com.pedidos360.repository.RedencionCuponRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class CuponesService {

    private static final Logger log = LoggerFactory.getLogger(CuponesService.class);
    private static final int FRAUD_BLOCK_MINUTES = 30;
    private static final int RETENTION_INTERACTION_THRESHOLD = 3;

    private final CuponRepository cuponRepository;
    private final RedencionCuponRepository redencionRepository;
    private final CuponBloqueoFraudeRepository bloqueoRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private final Map<String, AtomicInteger> clientEngagementCounters = new ConcurrentHashMap<>();

    @Value("${pedidos360.api.version:v1}")
    private String apiVersion;

    @Value("${pedidos360.kafka.topics.coupons:cupones-eventos}")
    private String couponsTopic;

    @Value("${pedidos360.kafka.topics.interactions:interacciones-user}")
    private String interactionsTopic;

    public CuponesService(
            CuponRepository cuponRepository,
            RedencionCuponRepository redencionRepository,
            CuponBloqueoFraudeRepository bloqueoRepository,
            KafkaTemplate<String, Object> kafkaTemplate) {
        this.cuponRepository = cuponRepository;
        this.redencionRepository = redencionRepository;
        this.bloqueoRepository = bloqueoRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    public List<Cupon> listarTodos() {
        return cuponRepository.findAll();
    }

    public List<Cupon> listarActivos() {
        LocalDateTime now = LocalDateTime.now();
        return cuponRepository.findByActivoTrueOrderByCodigoAsc().stream()
                .filter(c -> c.getFechaExpiracion() == null || c.getFechaExpiracion().isAfter(now))
                .filter(c -> c.getUsosActuales() < c.getUsosMaximos())
                .toList();
    }

    public List<RedencionCupon> listarRedencionesRecientes() {
        return redencionRepository.findTop20ByOrderByFechaDesc();
    }

    public List<CuponBloqueoFraude> listarBloqueosActivos() {
        return bloqueoRepository.findByBloqueadoHastaAfterOrderByBloqueadoHastaDesc(LocalDateTime.now());
    }

    @Transactional
    public Cupon crearCupon(CuponRequest request) {
        String normalizedCode = request.codigo().trim().toUpperCase();
        if (cuponRepository.findByCodigoIgnoreCase(normalizedCode).isPresent()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Ya existe un cupón con código " + normalizedCode);
        }
        validarReglasNegocioCupon(request);
        Cupon cupon = new Cupon();
        aplicarRequest(cupon, request, normalizedCode);
        return cuponRepository.save(cupon);
    }

    @Transactional
    public Cupon actualizarCupon(Long id, CuponRequest request) {
        Cupon existing = cuponRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Cupón no encontrado: " + id));
        String normalizedCode = request.codigo().trim().toUpperCase();
        Optional<Cupon> duplicate = cuponRepository.findByCodigoIgnoreCase(normalizedCode);
        if (duplicate.isPresent() && !duplicate.get().getId().equals(id)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Ya existe otro cupón con código " + normalizedCode);
        }
        validarReglasNegocioCupon(request);
        aplicarRequest(existing, request, normalizedCode);
        return cuponRepository.save(existing);
    }

    @Transactional
    public void eliminarCupon(Long id) {
        Cupon existing = cuponRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Cupón no encontrado: " + id));
        cuponRepository.delete(existing);
    }

    public ValidarCuponResponse validarCupon(ValidarCuponRequest request, String clientId) {
        String codigo = request.codigo().trim().toUpperCase();
        BigDecimal monto = request.montoCompra() != null ? request.montoCompra() : BigDecimal.ZERO;

        if (clientId != null && !clientId.isBlank()) {
            String key = clientId.trim().toLowerCase();
            Optional<CuponBloqueoFraude> bloqueo = bloqueoRepository.findByEntityKeyIgnoreCase(key);
            if (bloqueo.isPresent() && bloqueo.get().getBloqueadoHasta().isAfter(LocalDateTime.now())) {
                return new ValidarCuponResponse(
                        false,
                        true,
                        codigo,
                        null,
                        BigDecimal.ZERO,
                        monto,
                        monto,
                        "Uso de cupones bloqueado preventivamente por alerta de fraude: " + bloqueo.get().getMotivo(),
                        apiVersion
                );
            }
        }

        Optional<Cupon> opt = cuponRepository.findByCodigoIgnoreCase(codigo);
        if (opt.isEmpty()) {
            return invalidResponse(codigo, monto, "Cupón no encontrado: " + codigo);
        }

        Cupon cupon = opt.get();
        if (!cupon.isActivo()) {
            return invalidResponse(codigo, monto, "El cupón " + codigo + " se encuentra inactivo");
        }
        if (cupon.getFechaExpiracion() != null && cupon.getFechaExpiracion().isBefore(LocalDateTime.now())) {
            return invalidResponse(codigo, monto, "El cupón " + codigo + " expiró el " + cupon.getFechaExpiracion().toLocalDate());
        }
        if (cupon.getUsosActuales() >= cupon.getUsosMaximos()) {
            return invalidResponse(codigo, monto, "El cupón " + codigo + " alcanzó su límite máximo de usos");
        }
        BigDecimal min = cupon.getMontoMinimo() != null ? cupon.getMontoMinimo() : BigDecimal.ZERO;
        if (monto.compareTo(min) < 0) {
            return invalidResponse(codigo, monto, "El monto mínimo para aplicar " + codigo + " es $" + min.stripTrailingZeros().toPlainString() + " CLP");
        }

        BigDecimal descuento;
        if (cupon.getTipoDescuento() == TipoDescuento.PORCENTAJE) {
            BigDecimal pct = cupon.getValorDescuento().min(new BigDecimal("100"));
            descuento = monto.multiply(pct)
                    .divide(new BigDecimal("100"), 0, RoundingMode.HALF_UP);
        } else {
            descuento = cupon.getValorDescuento().setScale(0, RoundingMode.HALF_UP);
        }
        if (descuento.compareTo(monto) > 0) {
            descuento = monto;
        }
        BigDecimal montoFinal = monto.subtract(descuento).max(BigDecimal.ZERO);

        String effectiveClient = (clientId != null && !clientId.isBlank()) ? clientId.trim() : "guest";
        publishCouponEvent("CUPON_VALIDADO", codigo, effectiveClient, cupon.getTipoDescuento().name(), descuento, monto, montoFinal);
        publishInteraction(effectiveClient, codigo);

        return new ValidarCuponResponse(
                true,
                false,
                codigo,
                cupon.getTipoDescuento().name(),
                descuento,
                monto,
                montoFinal,
                "Cupón " + codigo + " aplicado (" + cupon.getDescripcion() + ")",
                apiVersion
        );
    }

    @Transactional
    public void registrarRedencionOrden(OrdenCreadaEvent event) {
        if (event == null || event.codigoCupon() == null || event.codigoCupon().isBlank()) {
            return;
        }
        if (event.orderId() == null) {
            throw new IllegalArgumentException("orderId requerido para registrar redención de cupón");
        }

        String codigo = event.codigoCupon().trim().toUpperCase();
        if (redencionRepository.existsByOrderIdAndCodigoCuponIgnoreCase(event.orderId(), codigo)) {
            log.debug("Redención duplicada ignorada idempotentemente: orderId={} codigo={}", event.orderId(), codigo);
            return;
        }

        Cupon cupon = cuponRepository.findByCodigoIgnoreCase(codigo)
                .orElseThrow(() -> new IllegalArgumentException("Cupón inexistente en OrdenCreadaEvent: " + codigo));

        if (!cupon.isActivo() || cupon.getUsosActuales() >= cupon.getUsosMaximos()
                || (cupon.getFechaExpiracion() != null && cupon.getFechaExpiracion().isBefore(LocalDateTime.now()))) {
            throw new IllegalArgumentException("Cupón no redimible para orderId=" + event.orderId() + ": " + codigo);
        }

        cupon.setUsosActuales(cupon.getUsosActuales() + 1);
        cuponRepository.save(cupon);

        BigDecimal descuento = event.descuento() != null ? event.descuento().max(BigDecimal.ZERO) : BigDecimal.ZERO;
        BigDecimal montoFinal = event.total() != null ? event.total().max(BigDecimal.ZERO) : BigDecimal.ZERO;
        BigDecimal montoOriginal = montoFinal.add(descuento);

        RedencionCupon redencion = new RedencionCupon();
        redencion.setOrderId(event.orderId());
        redencion.setCodigoCupon(codigo);
        redencion.setClienteEmail(event.clienteEmail() != null ? event.clienteEmail() : event.cliente());
        redencion.setMontoOriginal(montoOriginal);
        redencion.setDescuentoAplicado(descuento);
        redencion.setMontoFinal(montoFinal);
        redencionRepository.save(redencion);

        if (redencion.getClienteEmail() != null && !redencion.getClienteEmail().isBlank()) {
            clientEngagementCounters.remove(redencion.getClienteEmail().trim().toLowerCase());
        }

        publishCouponEvent("CUPON_REDIMIDO", codigo,
                redencion.getClienteEmail() != null ? redencion.getClienteEmail() : "cliente",
                cupon.getTipoDescuento().name(), descuento, montoOriginal, montoFinal);
    }

    @Transactional
    public void registrarBloqueoFraude(String entityKey, String reason) {
        if (entityKey == null || entityKey.isBlank()) {
            throw new IllegalArgumentException("entityKey de alerta de fraude es requerido");
        }
        String normalized = entityKey.trim().toLowerCase();
        CuponBloqueoFraude bloqueo = bloqueoRepository.findByEntityKeyIgnoreCase(normalized)
                .orElseGet(CuponBloqueoFraude::new);
        bloqueo.setEntityKey(normalized);
        bloqueo.setMotivo(reason != null && !reason.isBlank() ? reason : "Alerta antifraude recibida desde Kafka");
        bloqueo.setBloqueadoHasta(LocalDateTime.now().plusMinutes(FRAUD_BLOCK_MINUTES));
        bloqueoRepository.save(bloqueo);
    }

    @Transactional
    public void liberarBloqueoFraude(String entityKey) {
        String normalized = entityKey.trim().toLowerCase();
        bloqueoRepository.findByEntityKeyIgnoreCase(normalized).ifPresent(bloqueoRepository::delete);
    }

    public void registrarInteraccionStream(String clientId, String action) {
        if (clientId == null || clientId.isBlank() || action == null || action.isBlank()) {
            throw new IllegalArgumentException("clientId y action son requeridos en interacciones-user");
        }
        String key = clientId.trim().toLowerCase();
        String normalizedAction = action.trim().toLowerCase();
        if ("purchase".equals(normalizedAction) || "compra".equals(normalizedAction)) {
            clientEngagementCounters.remove(key);
            return;
        }
        if ("coupon_apply".equals(normalizedAction)) {
            return;
        }
        clientEngagementCounters.computeIfAbsent(key, k -> new AtomicInteger(0)).incrementAndGet();
    }

    public Map<String, Object> obtenerCuponSugerido(String clientId) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("apiVersion", apiVersion);
        if (clientId == null || clientId.isBlank()) {
            result.put("sugerido", false);
            result.put("interacciones", 0);
            return result;
        }
        String normalized = clientId.trim().toLowerCase();
        Optional<CuponBloqueoFraude> bloqueo = bloqueoRepository.findByEntityKeyIgnoreCase(normalized);
        if (bloqueo.isPresent() && bloqueo.get().getBloqueadoHasta().isAfter(LocalDateTime.now())) {
            result.put("sugerido", false);
            result.put("bloqueadoFraude", true);
            result.put("motivo", bloqueo.get().getMotivo());
            return result;
        }

        int count = clientEngagementCounters.getOrDefault(normalized, new AtomicInteger(0)).get();
        List<Cupon> activos = listarActivos();
        result.put("interacciones", count);
        result.put("umbralRetencion", RETENTION_INTERACTION_THRESHOLD);

        if (count >= RETENTION_INTERACTION_THRESHOLD && !activos.isEmpty()) {
            Cupon best = activos.stream()
                    .filter(c -> "DUOC10".equalsIgnoreCase(c.getCodigo()))
                    .findFirst()
                    .orElse(activos.get(0));
            result.put("sugerido", true);
            result.put("codigo", best.getCodigo());
            result.put("descripcion", best.getDescripcion());
            result.put("motivo", "Detectamos interés reciente en el catálogo sin compra finalizada");
        } else {
            result.put("sugerido", false);
        }
        return result;
    }

    private ValidarCuponResponse invalidResponse(String codigo, BigDecimal monto, String message) {
        return new ValidarCuponResponse(
                false,
                false,
                codigo,
                null,
                BigDecimal.ZERO,
                monto,
                monto,
                message,
                apiVersion
        );
    }

    private void validarReglasNegocioCupon(CuponRequest request) {
        if (request.tipoDescuento() == TipoDescuento.PORCENTAJE
                && request.valorDescuento().compareTo(new BigDecimal("100")) > 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "valorDescuento para PORCENTAJE no puede superar 100");
        }
    }

    private void aplicarRequest(Cupon cupon, CuponRequest request, String normalizedCode) {
        cupon.setCodigo(normalizedCode);
        cupon.setDescripcion(request.descripcion().trim());
        cupon.setTipoDescuento(request.tipoDescuento());
        cupon.setValorDescuento(request.valorDescuento());
        cupon.setMontoMinimo(request.montoMinimo() != null ? request.montoMinimo() : BigDecimal.ZERO);
        cupon.setUsosMaximos(request.usosMaximos() != null ? request.usosMaximos() : 100);
        cupon.setActivo(request.activo() != null ? request.activo() : true);
        cupon.setFechaExpiracion(request.fechaExpiracion());
    }

    private void publishCouponEvent(
            String eventType,
            String codigo,
            String clientId,
            String tipoDescuento,
            BigDecimal descuento,
            BigDecimal montoOriginal,
            BigDecimal montoFinal) {
        try {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("eventType", eventType);
            payload.put("codigo", codigo);
            payload.put("clientId", clientId);
            payload.put("tipoDescuento", tipoDescuento);
            payload.put("descuentoAplicado", descuento);
            payload.put("montoOriginal", montoOriginal);
            payload.put("montoFinal", montoFinal);
            payload.put("timestamp", System.currentTimeMillis());
            kafkaTemplate.send(couponsTopic, codigo, payload).get(1500, TimeUnit.MILLISECONDS);
        } catch (Exception ex) {
            log.warn("No se pudo publicar evento en {} (no bloquea operación): {}", couponsTopic, ex.getMessage());
        }
    }

    private void publishInteraction(String clientId, String codigo) {
        try {
            Map<String, Object> interaction = new LinkedHashMap<>();
            interaction.put("clientId", clientId);
            interaction.put("itemId", "COUPON-" + codigo);
            interaction.put("itemName", "Cupón " + codigo);
            interaction.put("category", "Promociones");
            interaction.put("action", "coupon_apply");
            interaction.put("weight", 1.5);
            interaction.put("timestamp", System.currentTimeMillis());
            kafkaTemplate.send(interactionsTopic, clientId, interaction).get(1500, TimeUnit.MILLISECONDS);
        } catch (Exception ex) {
            log.warn("No se pudo publicar clickstream de cupón en {}: {}", interactionsTopic, ex.getMessage());
        }
    }
}
