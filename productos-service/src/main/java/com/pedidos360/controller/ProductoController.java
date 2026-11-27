package com.pedidos360.controller;

import com.pedidos360.model.Producto;
import com.pedidos360.service.ClickstreamEventPublisher;
import com.pedidos360.service.ProductoService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/productos")
public class ProductoController {

    private final ProductoService productoService;
    private final ClickstreamEventPublisher clickstreamPublisher;

    @Autowired
    public ProductoController(ProductoService productoService, ClickstreamEventPublisher clickstreamPublisher) {
        this.productoService = productoService;
        this.clickstreamPublisher = clickstreamPublisher;
    }

    public ProductoController(ProductoService productoService) {
        this(productoService, null);
    }

    @GetMapping
    public ResponseEntity<List<Producto>> getAll() {
        return ResponseEntity.ok(productoService.findAll());
    }

    @GetMapping("/{id}")
    public ResponseEntity<Producto> getById(
            @PathVariable Long id,
            @RequestParam(name = "userId", required = false) String userIdParam,
            Authentication authentication,
            HttpServletRequest request) {
        return productoService.findById(id)
                .map(producto -> {
                    if (clickstreamPublisher != null) {
                        String clientId = resolveClientId(userIdParam, authentication, request);
                        clickstreamPublisher.publishProductView(clientId, producto);
                    }
                    return ResponseEntity.ok(producto);
                })
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/{id}/vista")
    public ResponseEntity<Map<String, Object>> recordProductView(
            @PathVariable Long id,
            @RequestParam(name = "userId", required = false) String userIdParam,
            Authentication authentication,
            HttpServletRequest request) {
        return productoService.findById(id)
                .map(producto -> {
                    String clientId = resolveClientId(userIdParam, authentication, request);
                    if (clickstreamPublisher != null) {
                        clickstreamPublisher.publishProductView(clientId, producto);
                    }
                    return ResponseEntity.accepted().body(Map.<String, Object>of(
                            "status", "VIEW_PUBLISHED",
                            "productId", id,
                            "codigo", producto.getCodigo() != null ? producto.getCodigo() : "",
                            "clientId", clientId
                    ));
                })
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping
    public ResponseEntity<Producto> create(@Valid @RequestBody Producto producto) {
        Producto created = productoService.create(producto);
        return ResponseEntity.created(URI.create("/api/v1/productos/" + created.getId())).body(created);
    }

    @PutMapping("/{id}")
    public ResponseEntity<Producto> update(
            @PathVariable Long id,
            @Valid @RequestBody Producto producto) {
        return productoService.update(id, producto)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PutMapping("/{id}/stock")
    public ResponseEntity<Producto> adjustStock(
            @PathVariable Long id,
            @RequestBody(required = false) Map<String, Integer> payload) {
        Integer stock = payload != null ? payload.get("stock") : null;
        Integer delta = payload != null ? payload.get("delta") : null;
        return productoService.adjustStock(id, stock, delta)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable Long id) {
        if (productoService.deleteById(id)) {
            return ResponseEntity.noContent().build();
        }
        return ResponseEntity.notFound().build();
    }

    private static String resolveClientId(String userIdParam, Authentication auth, HttpServletRequest request) {
        if (auth instanceof JwtAuthenticationToken jwtAuth) {
            var claims = jwtAuth.getToken().getClaims();
            for (String key : List.of("preferred_username", "email", "oid", "sub")) {
                Object val = claims.get(key);
                if (val instanceof String s && !s.isBlank()) {
                    return s.trim();
                }
            }
        }
        if (request != null) {
            String headerUser = request.getHeader("X-User-Id");
            if (headerUser != null && !headerUser.isBlank()) {
                return headerUser.trim();
            }
            String demoUser = request.getHeader("X-Demo-User");
            if (demoUser != null && !demoUser.isBlank()) {
                return demoUser.trim();
            }
        }
        if (userIdParam != null && !userIdParam.isBlank()) {
            return userIdParam.trim();
        }
        return "guest";
    }
}
