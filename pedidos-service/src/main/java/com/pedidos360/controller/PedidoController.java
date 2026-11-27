package com.pedidos360.controller;

import com.pedidos360.model.Pedido;
import com.pedidos360.service.PedidoService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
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
import org.springframework.web.server.ResponseStatusException;

import java.net.URI;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

@RestController
@RequestMapping("/api/v1/pedidos")
public class PedidoController {

    private final PedidoService pedidoService;

    public PedidoController(PedidoService pedidoService) {
        this.pedidoService = pedidoService;
    }

    @GetMapping
    public ResponseEntity<List<Pedido>> getAll(Authentication authentication) {
        if (authentication instanceof JwtAuthenticationToken jwtAuth && !isStaff(authentication)) {
            return ResponseEntity.ok(pedidoService.findByClienteEmails(resolveTrustedJwtIdentifiers(jwtAuth)));
        }
        return ResponseEntity.ok(pedidoService.findAll());
    }

    @GetMapping("/{id}")
    public ResponseEntity<Pedido> getById(@PathVariable Long id, Authentication authentication) {
        return pedidoService.findById(id)
                .map(pedido -> {
                    if (authentication instanceof JwtAuthenticationToken jwtAuth && !isStaff(authentication)) {
                        Set<String> callerIds = resolveTrustedJwtIdentifiers(jwtAuth);
                        String ownerEmail = pedido.getClienteEmail() != null
                                ? pedido.getClienteEmail().trim().toLowerCase(Locale.ROOT)
                                : "";
                        if (ownerEmail.isEmpty() || !callerIds.contains(ownerEmail)) {
                            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "No autorizado para ver esta orden");
                        }
                    }
                    return ResponseEntity.ok(pedido);
                })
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

    private static boolean isStaff(Authentication auth) {
        if (auth == null || auth.getAuthorities() == null) {
            return false;
        }
        return auth.getAuthorities().stream()
                .map(a -> a.getAuthority())
                .anyMatch(role -> "ROLE_Administrador".equalsIgnoreCase(role)
                        || "ROLE_ADMIN".equalsIgnoreCase(role)
                        || "ROLE_Despachador".equalsIgnoreCase(role));
    }

    private static Set<String> resolveTrustedJwtIdentifiers(JwtAuthenticationToken jwtAuth) {
        Set<String> identifiers = new LinkedHashSet<>();
        var claims = jwtAuth.getToken().getClaims();
        for (String key : List.of("email", "preferred_username", "cognito:username", "upn", "oid", "sub")) {
            Object val = claims.get(key);
            if (val instanceof String s && !s.isBlank()) {
                identifiers.add(s.trim().toLowerCase(Locale.ROOT));
            }
        }
        return identifiers;
    }

    private static String resolveClientIdentifier(Authentication auth, HttpServletRequest request) {
        if (auth instanceof JwtAuthenticationToken jwtAuth) {
            var claims = jwtAuth.getToken().getClaims();
            for (String key : List.of("email", "preferred_username", "cognito:username", "upn", "oid", "sub")) {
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
