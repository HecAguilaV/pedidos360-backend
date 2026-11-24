package com.pedidos360.analytics;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.pedidos360.analytics.service.KafkaAdminService;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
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
import java.util.Map;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "aws.dynamodb.endpoint=http://127.0.0.1:19999",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"
})
@AutoConfigureMockMvc
@ActiveProfiles("prod")
class AnalyticsSecurityProdIntegrationTest {

    private static HttpServer jwksServer;
    private static RSAKey trustedKey;
    private static RSAKey attackerKey;
    private static String azureIssuer;
    private static String cognitoIssuer;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private KafkaAdminService kafkaAdminService;

    @DynamicPropertySource
    static void registerDynamicJwksProperties(DynamicPropertyRegistry registry) throws Exception {
        trustedKey = new RSAKeyGenerator(2048).keyID("trusted-kid").generate();
        attackerKey = new RSAKeyGenerator(2048).keyID("attacker-kid").generate();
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
        azureIssuer = "http://127.0.0.1:" + port + "/tenant-azure";
        cognitoIssuer = "http://127.0.0.1:" + port + "/us-east-1_PoolReal";

        registry.add("JWT_ISSUER", () -> azureIssuer);
        registry.add("JWT_AUDIENCE", () -> "api://4c9cb95d-2a2e-4f3c-88eb-1fbe551829b5");
        registry.add("COGNITO_ISSUER", () -> cognitoIssuer);
    }

    @AfterAll
    static void stopJwksServer() {
        if (jwksServer != null) {
            jwksServer.stop(0);
        }
    }

    @Test
    void shouldEnforceProdJwtIssuerAudienceAndAdminRolesOverRealHttpFilterChain() throws Exception {
        when(kafkaAdminService.listTopics()).thenReturn(List.of(Map.of("name", "interacciones-user")));

        // 1. Public endpoints remain open in prod
        mockMvc.perform(get("/api/v1/analytics/recomendaciones"))
                .andExpect(status().isOk());
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk());

        // 2. Admin endpoint rejects missing token with 401
        mockMvc.perform(get("/api/v1/kafka/admin/topics"))
                .andExpect(status().isUnauthorized());

        // 3. Attacker Cognito User Pool (different pool ID) is strictly rejected with 401 (no regex wildcard bypass)
        String foreignPoolToken = signToken(trustedKey, new JWTClaimsSet.Builder()
                .issuer("https://cognito-idp.us-east-1.amazonaws.com/us-east-1_AttackerPool99")
                .subject("hacker")
                .claim("cognito:groups", List.of("ADMIN"))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/kafka/admin/topics")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + foreignPoolToken))
                .andExpect(status().isUnauthorized());

        // 4. Azure token with wrong audience is rejected with 401
        String wrongAudAzureToken = signToken(trustedKey, new JWTClaimsSet.Builder()
                .issuer(azureIssuer)
                .audience("api://wrong-client-id")
                .subject("admin-wrong-aud")
                .claim("roles", List.of("Administrador"))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/kafka/admin/topics")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + wrongAudAzureToken))
                .andExpect(status().isUnauthorized());

        // 5. Valid Cognito customer token (no admin group -> ROLE_Usuario) gets 403 Forbidden on admin & load-test
        String customerToken = signToken(trustedKey, new JWTClaimsSet.Builder()
                .issuer(cognitoIssuer)
                .subject("customer-1")
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/kafka/admin/topics")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/api/v1/analytics/load-test")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customerToken))
                .andExpect(status().isForbidden());

        // 6. Valid Azure Administrador token with matching audience gets 200 OK
        String validAzureAdminToken = signToken(trustedKey, new JWTClaimsSet.Builder()
                .issuer(azureIssuer)
                .audience("api://4c9cb95d-2a2e-4f3c-88eb-1fbe551829b5")
                .subject("azure-admin")
                .claim("roles", List.of("Administrador"))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/kafka/admin/topics")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validAzureAdminToken))
                .andExpect(status().isOk());

        // 7. Token signed with wrong RSA key is rejected with 401
        String forgedSignatureToken = signToken(attackerKey, new JWTClaimsSet.Builder()
                .issuer(cognitoIssuer)
                .subject("forger")
                .claim("cognito:groups", List.of("ADMIN"))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
        mockMvc.perform(get("/api/v1/kafka/admin/topics")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + forgedSignatureToken))
                .andExpect(status().isUnauthorized());
    }

    private static String signToken(RSAKey key, JWTClaimsSet claims) throws Exception {
        SignedJWT jwt = new SignedJWT(
                new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.getKeyID()).build(),
                claims
        );
        jwt.sign(new RSASSASigner(key));
        return jwt.serialize();
    }
}
