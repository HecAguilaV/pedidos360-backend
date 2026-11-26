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

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:pagossec;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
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
class PagosSecurityProdIntegrationTest {

    private static HttpServer jwksServer;
    private static RSAKey trustedKey;
    private static String cognitoIssuer;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private RabbitTemplate rabbitTemplate;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) throws Exception {
        trustedKey = new RSAKeyGenerator(2048).keyID("pagos-kid").generate();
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

        int port = jwksServer.getAddress().getPort();
        cognitoIssuer = "http://127.0.0.1:" + port + "/us-east-1_RealPool";

        // Intentionally leave JWT_ISSUER blank to prove prod startup does NOT crash when only one issuer is set
        registry.add("JWT_ISSUER", () -> "");
        registry.add("COGNITO_ISSUER", () -> cognitoIssuer);
    }

    @AfterAll
    static void tearDown() {
        if (jwksServer != null) {
            jwksServer.stop(0);
        }
    }

    @Test
    void shouldBootWithBlankAzureIssuerRejectForeignPoolsAndEnforceRoleBoundaries() throws Exception {
        // 1. Health is public; payments, antifraud & ops rabbitmq require authentication
        mockMvc.perform(get("/actuator/health")).andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/pagos")).andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/pagos/antifraude/alertas")).andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/pagos/ops/rabbitmq/queues")).andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/pagos/ops/rabbitmq/queues")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer fake"))
                .andExpect(status().isUnauthorized());

        // 2. Foreign Cognito User Pool is rejected with 401 (no wildcard pool bypass)
        String foreignPoolJwt = signToken(new JWTClaimsSet.Builder()
                .issuer("https://cognito-idp.us-east-1.amazonaws.com/us-east-1_EvilPool")
                .subject("hacker")
                .claim("cognito:groups", List.of("ADMIN"))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/pagos")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + foreignPoolJwt))
                .andExpect(status().isUnauthorized());

        // 3. Regular Cognito customer (ROLE_Usuario) can read /api/v1/pagos/status, but gets 403 on antifraud admin endpoints
        String customerJwt = signToken(new JWTClaimsSet.Builder()
                .issuer(cognitoIssuer)
                .subject("customer-1")
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/pagos/status")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerJwt))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/pagos/antifraude/alertas")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerJwt))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/pagos/antifraude/estados")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerJwt))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/pagos/ops/rabbitmq/queues")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerJwt))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/api/v1/pagos/ops/rabbitmq/queues")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerJwt)
                        .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"cola-sec\"}"))
                .andExpect(status().isForbidden());

        // 4. Lowercase Cognito group "administrador" normalizes to ROLE_Administrador and gets 200 OK
        String lowercaseAdminJwt = signToken(new JWTClaimsSet.Builder()
                .issuer(cognitoIssuer)
                .subject("cognito-admin")
                .claim("cognito:groups", List.of("administrador"))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/pagos/antifraude/alertas")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + lowercaseAdminJwt))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/pagos/ops/rabbitmq/queues")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + lowercaseAdminJwt))
                .andExpect(status().isOk());
    }

    private static String signToken(JWTClaimsSet claims) throws Exception {
        SignedJWT jwt = new SignedJWT(
                new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(trustedKey.getKeyID()).build(),
                claims
        );
        jwt.sign(new RSASSASigner(trustedKey));
        return jwt.serialize();
    }
}
