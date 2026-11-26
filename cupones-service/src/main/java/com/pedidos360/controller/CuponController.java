package com.pedidos360.controller;

import com.pedidos360.controller.dto.CuponRequest;
import com.pedidos360.controller.dto.ValidarCuponRequest;
import com.pedidos360.controller.dto.ValidarCuponResponse;
import com.pedidos360.domain.Cupon;
import com.pedidos360.domain.CuponBloqueoFraude;
import com.pedidos360.domain.RedencionCupon;
import com.pedidos360.service.CuponesService;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/cupones")
public class CuponController {

    private final CuponesService cuponesService;

    @Value("${pedidos360.api.version:v1}")
    private String apiVersion;

    @Value("${pedidos360.api.semantic-version:1.0.0}")
    private String semanticVersion;

    public CuponController(CuponesService cuponesService) {
        this.cuponesService = cuponesService;
    }

    @GetMapping("/version")
    public ResponseEntity<Map<String, String>> version() {
        Map<String, String> info = new LinkedHashMap<>();
        info.put("service", "cupones-service");
        info.put("apiVersion", apiVersion);
        info.put("semanticVersion", semanticVersion);
        info.put("basePath", "/api/v1/cupones");
        return ResponseEntity.ok(info);
    }

    @GetMapping("/activos")
    public ResponseEntity<List<Cupon>> listarActivos() {
        return ResponseEntity.ok(cuponesService.listarActivos());
    }

    @PostMapping("/validar")
    public ResponseEntity<ValidarCuponResponse> validarCupon(
            @Valid @RequestBody ValidarCuponRequest request,
            @AuthenticationPrincipal Jwt jwt,
            @RequestHeader(value = "X-User-Id", required = false) String userHeader) {
        String clientId = resolveClientId(jwt, userHeader, request.clientId());
        ValidarCuponResponse response = cuponesService.validarCupon(request, clientId);
        if (response.bloqueadoFraude()) {
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).body(response);
        }
        return ResponseEntity.ok(response);
    }

    @GetMapping("/sugerido")
    public ResponseEntity<Map<String, Object>> sugerido(
            @AuthenticationPrincipal Jwt jwt,
            @RequestHeader(value = "X-User-Id", required = false) String userHeader,
            @RequestParam(value = "clientId", required = false) String queryClientId) {
        String clientId = resolveClientId(jwt, userHeader, queryClientId);
        return ResponseEntity.ok(cuponesService.obtenerCuponSugerido(clientId));
    }

    @GetMapping
    public ResponseEntity<List<Cupon>> listarTodos() {
        return ResponseEntity.ok(cuponesService.listarTodos());
    }

    @PostMapping
    public ResponseEntity<Cupon> crear(@Valid @RequestBody CuponRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(cuponesService.crearCupon(request));
    }

    @PutMapping("/{id}")
    public ResponseEntity<Cupon> actualizar(@PathVariable Long id, @Valid @RequestBody CuponRequest request) {
        return ResponseEntity.ok(cuponesService.actualizarCupon(id, request));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> eliminar(@PathVariable Long id) {
        cuponesService.eliminarCupon(id);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/redenciones")
    public ResponseEntity<List<RedencionCupon>> redenciones() {
        return ResponseEntity.ok(cuponesService.listarRedencionesRecientes());
    }

    @GetMapping("/bloqueos")
    public ResponseEntity<List<CuponBloqueoFraude>> bloqueos() {
        return ResponseEntity.ok(cuponesService.listarBloqueosActivos());
    }

    @DeleteMapping("/bloqueos/{entityKey}")
    public ResponseEntity<Void> liberarBloqueo(@PathVariable String entityKey) {
        cuponesService.liberarBloqueoFraude(entityKey);
        return ResponseEntity.noContent().build();
    }

    private static String resolveClientId(Jwt jwt, String headerClient, String fallback) {
        if (jwt != null) {
            String email = jwt.getClaimAsString("email");
            if (email != null && !email.isBlank()) {
                return email.trim();
            }
            String preferred = jwt.getClaimAsString("preferred_username");
            if (preferred != null && !preferred.isBlank()) {
                return preferred.trim();
            }
            if (jwt.getSubject() != null && !jwt.getSubject().isBlank()) {
                return jwt.getSubject().trim();
            }
        }
        if (headerClient != null && !headerClient.isBlank()) {
            return headerClient.trim();
        }
        return fallback != null ? fallback.trim() : null;
    }
}
