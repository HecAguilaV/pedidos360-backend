package com.pedidos360.controller;

import com.pedidos360.model.Pedido;
import com.pedidos360.service.PedidoService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;

@RestController
@RequestMapping("/api/v1/pedidos")
public class PedidoController {

    private final PedidoService pedidoService;

    public PedidoController(PedidoService pedidoService) {
        this.pedidoService = pedidoService;
    }

    @GetMapping
    public ResponseEntity<List<Pedido>> getAll() {
        return ResponseEntity.ok(pedidoService.findAll());
    }

    @GetMapping("/{id}")
    public ResponseEntity<Pedido> getById(@PathVariable Long id) {
        return pedidoService.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping
    public ResponseEntity<Pedido> create(
            @Valid @RequestBody Pedido pedido,
            Authentication authentication,
            HttpServletRequest request) {
        if (pedido.getClienteEmail() == null || pedido.getClienteEmail().isBlank()) {
            String resolvedClient = resolveClientIdentifier(authentication, request);
            if (resolvedClient != null) {
                pedido.setClienteEmail(resolvedClient);
            }
        }
        Pedido created = pedidoService.create(pedido);
        return ResponseEntity.created(URI.create("/api/v1/pedidos/" + created.getId())).body(created);
    }

    public ResponseEntity<Pedido> create(Pedido pedido) {
        return create(pedido, null, null);
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable Long id) {
        if (pedidoService.deleteById(id)) {
            return ResponseEntity.noContent().build();
        }
        return ResponseEntity.notFound().build();
    }

    private static String resolveClientIdentifier(Authentication auth, HttpServletRequest request) {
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
        return null;
    }
}
