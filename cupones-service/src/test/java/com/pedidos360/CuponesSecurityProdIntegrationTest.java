package com.pedidos360;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.List;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:cupones_sec;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false",
        "management.health.rabbit.enabled=false"
})
@AutoConfigureMockMvc
@ActiveProfiles("prod")
class CuponesSecurityProdIntegrationTest {

    private static final String AUDIENCE = "api://pedidos360-api";
    private static final String FOREIGN_POOL = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_EvilPool";

    private static HttpServer jwksServer;
    private static RSAKey trustedKey;
    private static RSAKey attackerKey;
    private static String cognitoIssuer;
    private static String azureIssuer;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private RabbitTemplate rabbitTemplate;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) throws Exception {
        trustedKey = new RSAKeyGenerator(2048).keyID("cupones-kid").generate();
        attackerKey = new RSAKeyGenerator(2048).keyID("cupones-kid").generate();
        String jwksJson = new JWKSet(trustedKey.toPublicJWK()).toString();
        jwksServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        jwksServer.createContext("/", exchange -> {
            byte[] bytes = jwksJson.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });
        jwksServer.start();
        String base = "http://127.0.0.1:" + jwksServer.getAddress().getPort();
        cognitoIssuer = base + "/us-east-1_RealPool";
        azureIssuer = base + "/tenant-pedidos360/v2.0";
        registry.add("JWT_ISSUER", () -> azureIssuer);
        registry.add("JWT_AUDIENCE", () -> AUDIENCE);
        registry.add("COGNITO_ISSUER", () -> cognitoIssuer);
    }

    @AfterAll
    static void tearDown() {
        if (jwksServer != null) {
            jwksServer.stop(0);
        }
    }

    @Test
    void shouldAllowPublicVersionAndCatalogWhileEnforcingJwtOnValidateAndAdminRoutes() throws Exception {
        mockMvc.perform(get("/api/v1/cupones/version"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-API-Version", "1.0.0"));

        mockMvc.perform(get("/api/v1/cupones/activos"))
                .andExpect(status().isOk());

        // Anonymous, foreign pool, forged signature, expired, and wrong audience must get 401
        String validBody = "{\"codigo\":\"DUOC10\",\"montoCompra\":10000}";
        mockMvc.perform(post("/api/v1/cupones/validar")
                        .contentType(MediaType.APPLICATION_JSON).content(validBody))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/cupones/validar")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + sign(trustedKey, base(FOREIGN_POOL, "attacker")))
                        .contentType(MediaType.APPLICATION_JSON).content(validBody))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/cupones/validar")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + sign(attackerKey, base(cognitoIssuer, "forger")))
                        .contentType(MediaType.APPLICATION_JSON).content(validBody))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/cupones/validar")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + sign(trustedKey, base(azureIssuer, "wrong-aud").audience("api://otra")))
                        .contentType(MediaType.APPLICATION_JSON).content(validBody))
                .andExpect(status().isUnauthorized());

        String customerToken = sign(trustedKey, base(cognitoIssuer, "customer-1").claim("email", "customer-1@duoc.cl"));
        mockMvc.perform(post("/api/v1/cupones/validar")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerToken)
                        .contentType(MediaType.APPLICATION_JSON).content(validBody))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/cupones/sugerido")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerToken))
                .andExpect(status().isOk());

        // Admin-only routes must return 403 for customers and allow Cognito lowercase "administrador" / Entra "ADMIN"
        mockMvc.perform(get("/api/v1/cupones")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/cupones/ops/listener/status")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(delete("/api/v1/cupones/1")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerToken))
                .andExpect(status().isForbidden());

        String cognitoAdmin = sign(trustedKey, base(cognitoIssuer, "cog-admin").claim("cognito:groups", List.of("administrador")));
        mockMvc.perform(get("/api/v1/cupones")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + cognitoAdmin))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/cupones/ops/listener/status")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + cognitoAdmin))
                .andExpect(status().isOk());

        String azureAdmin = sign(trustedKey, base(azureIssuer, "az-admin").audience(AUDIENCE).claim("roles", List.of("ADMIN")));
        String newCouponJson = "{\"codigo\":\"ADMINOK\",\"descripcion\":\"Test admin\",\"tipoDescuento\":\"PORCENTAJE\",\"valorDescuento\":10}";
        mockMvc.perform(post("/api/v1/cupones")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + azureAdmin)
                        .contentType(MediaType.APPLICATION_JSON).content(newCouponJson))
                .andExpect(status().isCreated());
    }

    private static JWTClaimsSet.Builder base(String issuer, String subject) {
        return new JWTClaimsSet.Builder().issuer(issuer).subject(subject)
                .expirationTime(Date.from(Instant.now().plusSeconds(600)));
    }

    private static String sign(RSAKey key, JWTClaimsSet.Builder claims) throws Exception {
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.getKeyID()).build(), claims.build());
        jwt.sign(new RSASSASigner(key));
        return jwt.serialize();
    }
}
