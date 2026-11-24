package com.pedidos360;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.pedidos360.config.SecurityConfig;
import com.pedidos360.repository.CartItemRepository;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:carritosec;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.kafka.bootstrap-servers=127.0.0.1:1"
})
@AutoConfigureMockMvc
@ActiveProfiles("prod")
class CarritoSecurityProdIntegrationTest {

    private static final String AUDIENCE = "api://pedidos360-api";
    private static final String FOREIGN_POOL = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_EvilPool";

    private static HttpServer jwksServer;
    private static RSAKey trustedKey;
    private static RSAKey attackerKey;
    private static String cognitoIssuer;
    private static String azureIssuer;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private CartItemRepository cartItemRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private RabbitTemplate rabbitTemplate;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) throws Exception {
        trustedKey = new RSAKeyGenerator(2048).keyID("p360-kid").generate();
        attackerKey = new RSAKeyGenerator(2048).keyID("p360-kid").generate();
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
        registry.add("JWT_AUDIENCE", () -> AUDIENCE + ",pedidos360-api");
        registry.add("COGNITO_ISSUER", () -> cognitoIssuer);
    }

    @AfterAll
    static void tearDown() {
        if (jwksServer != null) {
            jwksServer.stop(0);
        }
    }

    @Test
    void shouldRejectForgedForeignExpiredAndWrongAudienceTokensWith401() throws Exception {
        assertCartStatus(null, 401);
        assertCartStatus(sign(trustedKey, base(FOREIGN_POOL, "hacker").claim("cognito:groups", List.of("ADMIN"))), 401);
        assertCartStatus(sign(attackerKey, base(cognitoIssuer, "forger")), 401);
        assertCartStatus(sign(trustedKey, new JWTClaimsSet.Builder().issuer(cognitoIssuer).subject("old")
                .expirationTime(Date.from(Instant.now().minusSeconds(300)))), 401);
        assertCartStatus(sign(trustedKey, base(azureIssuer, "azure-user").audience("api://otra-app")), 401);
        assertCartStatus(sign(trustedKey, base(azureIssuer, "azure-user").audience(AUDIENCE)), 200);
        // In prod, anonymous /auth/me must NOT return the dev demo identity with ROLE_ADMIN
        mockMvc.perform(get("/api/v1/auth/me")).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldScopeCartToJwtIdentityIgnoringSpoofedHeaderAndExposeCognitoGroupsInAuthMe() throws Exception {
        String ana = sign(trustedKey, base(cognitoIssuer, "sub-ana").claim("email", "ana@duoc.cl"));
        String mallory = sign(trustedKey, base(cognitoIssuer, "sub-mallory").claim("email", "mallory@duoc.cl"));

        mockMvc.perform(post("/api/v1/carrito/items")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ana)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"productCode\":\"PROD-002\",\"productName\":\"Mouse\",\"unitPrice\":29990,\"quantity\":2}"))
                .andExpect(status().isCreated());
        assertThat(cartItemRepository.findByUserIdOrderByCreatedAtDesc("ana@duoc.cl")).hasSize(1);

        // Mallory spoofs X-User-Id: the verified JWT identity wins, so she sees only her own (empty) cart
        mockMvc.perform(get("/api/v1/carrito")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + mallory)
                        .header("X-User-Id", "ana@duoc.cl"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty());

        // Cognito groups are reported as roles (previously only Entra "roles" were read)
        String dispatcher = sign(trustedKey, base(cognitoIssuer, "sub-disp")
                .claim("email", "despacho@duoc.cl")
                .claim("cognito:groups", List.of("Despachador")));
        String meBody = mockMvc.perform(get("/api/v1/auth/me").header(HttpHeaders.AUTHORIZATION, "Bearer " + dispatcher))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.authenticated").value(true))
                .andExpect(jsonPath("$.userId").value("sub-disp"))
                .andExpect(jsonPath("$.name").value("despacho@duoc.cl"))
                .andReturn().getResponse().getContentAsString();
        JsonNode roles = objectMapper.readTree(meBody).get("roles");
        List<String> roleList = new ArrayList<>();
        roles.forEach(n -> roleList.add(n.asText()));
        assertThat(roleList).containsExactly("Despachador");

        // Ops endpoints: customer 403, lowercase Cognito "administrador" 200
        mockMvc.perform(get("/api/v1/carrito/ops/listener/status").header(HttpHeaders.AUTHORIZATION, "Bearer " + ana))
                .andExpect(status().isForbidden());
        String cogAdmin = sign(trustedKey, base(cognitoIssuer, "cog-admin").claim("cognito:groups", List.of("administrador")));
        mockMvc.perform(get("/api/v1/carrito/ops/listener/status").header(HttpHeaders.AUTHORIZATION, "Bearer " + cogAdmin))
                .andExpect(status().isOk());
    }

    @Test
    void shouldBuildDecoderWithBlankAzureIssuerAndTrustOnlyTheConfiguredCognitoPool() throws Exception {
        SecurityConfig config = new SecurityConfig();
        ReflectionTestUtils.setField(config, "azureIssuer", "");
        ReflectionTestUtils.setField(config, "jwtAudience", "");
        ReflectionTestUtils.setField(config, "cognitoIssuer", cognitoIssuer);
        JwtDecoder decoder = config.jwtDecoder();

        assertThat(decoder.decode(sign(trustedKey, base(cognitoIssuer, "lab-user"))).getSubject()).isEqualTo("lab-user");
        assertThatThrownBy(() -> decoder.decode(sign(trustedKey, base(azureIssuer, "azure-user").audience(AUDIENCE))))
                .isInstanceOf(BadJwtException.class);
        assertThatThrownBy(() -> decoder.decode(sign(trustedKey, base(FOREIGN_POOL, "hacker"))))
                .isInstanceOf(BadJwtException.class);
    }

    private void assertCartStatus(String token, int expected) throws Exception {
        var request = get("/api/v1/carrito");
        if (token != null) {
            request.header(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        }
        mockMvc.perform(request).andExpect(status().is(expected));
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
