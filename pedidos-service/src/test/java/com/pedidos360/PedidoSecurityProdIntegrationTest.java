package com.pedidos360;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.pedidos360.config.SecurityConfig;
import com.pedidos360.model.Pedido;
import com.pedidos360.repository.PedidoRepository;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import java.io.OutputStream;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:pedidossec;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.kafka.bootstrap-servers=127.0.0.1:1"
})
@AutoConfigureMockMvc
@ActiveProfiles("prod")
class PedidoSecurityProdIntegrationTest {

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
    private PedidoRepository pedidoRepository;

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
        assertListStatus(null, 401);
        assertListStatus(sign(trustedKey, base(FOREIGN_POOL, "hacker").claim("cognito:groups", List.of("ADMIN"))), 401);
        assertListStatus(sign(attackerKey, base(cognitoIssuer, "forger")), 401);
        assertListStatus(sign(trustedKey, new JWTClaimsSet.Builder().issuer(cognitoIssuer).subject("old")
                .expirationTime(Date.from(Instant.now().minusSeconds(300)))), 401);
        assertListStatus(sign(trustedKey, base(azureIssuer, "azure-user").audience("api://otra-app")), 401);
        assertListStatus(sign(trustedKey, base(azureIssuer, "azure-user").audience(AUDIENCE)), 200);
    }

    @Test
    void shouldEnforceOrderRoleBoundariesIncludingLowercaseDispatcherAndAdminOnlyDelete() throws Exception {
        Long orderId = pedidoRepository.findAll().get(0).getId();
        String customer = sign(trustedKey, base(cognitoIssuer, "customer-1"));

        assertListStatus(customer, 200);
        // Cognito groups are case-sensitive strings: "despachador" must still map to ROLE_Despachador
        assertListStatus(sign(trustedKey, base(cognitoIssuer, "dispatcher").claim("cognito:groups", List.of("despachador"))), 200);
        // An unknown group grants no role and does NOT fall back to ROLE_Usuario
        assertListStatus(sign(trustedKey, base(cognitoIssuer, "warehouse").claim("cognito:groups", List.of("Bodega"))), 403);

        mockMvc.perform(delete("/api/v1/pedidos/" + orderId).header(HttpHeaders.AUTHORIZATION, "Bearer " + customer))
                .andExpect(status().isForbidden());
        assertThat(pedidoRepository.findById(orderId)).isPresent();

        String azureAdmin = sign(trustedKey, base(azureIssuer, "azure-admin").audience(AUDIENCE)
                .claim("roles", List.of("Administrador")));
        mockMvc.perform(delete("/api/v1/pedidos/" + orderId).header(HttpHeaders.AUTHORIZATION, "Bearer " + azureAdmin))
                .andExpect(status().isNoContent());
        assertThat(pedidoRepository.findById(orderId)).isEmpty();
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

    @Test
    void shouldIsolateOrdersPerCustomerWhileAllowingStaffToViewAll() throws Exception {
        Pedido anaOrder = new Pedido("Ana Perez", "PAGADO", new BigDecimal("50000"));
        anaOrder.setClienteEmail("ana@duocuc.cl");
        anaOrder = pedidoRepository.save(anaOrder);

        Pedido bobOrder = new Pedido("Bob Silva", "PENDIENTE_WEBPAY", new BigDecimal("75000"));
        bobOrder.setClienteEmail("bob@duocuc.cl");
        bobOrder = pedidoRepository.save(bobOrder);

        String anaToken = sign(trustedKey, base(cognitoIssuer, "sub-ana").claim("email", "ana@duocuc.cl"));
        String bobToken = sign(trustedKey, base(cognitoIssuer, "sub-bob").claim("email", "bob@duocuc.cl"));
        String dispatcherToken = sign(trustedKey, base(cognitoIssuer, "disp-1").claim("cognito:groups", List.of("Despachador")));

        // Ana only sees her own order in GET /api/v1/pedidos
        mockMvc.perform(get("/api/v1/pedidos").header(HttpHeaders.AUTHORIZATION, "Bearer " + anaToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].clienteEmail").value("ana@duocuc.cl"));

        // Bob only sees his own order in GET /api/v1/pedidos
        mockMvc.perform(get("/api/v1/pedidos").header(HttpHeaders.AUTHORIZATION, "Bearer " + bobToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].clienteEmail").value("bob@duocuc.cl"));

        // Ana cannot read Bob's order by ID -> 403 Forbidden
        mockMvc.perform(get("/api/v1/pedidos/" + bobOrder.getId()).header(HttpHeaders.AUTHORIZATION, "Bearer " + anaToken))
                .andExpect(status().isForbidden());

        // Ana can read her own order by ID
        mockMvc.perform(get("/api/v1/pedidos/" + anaOrder.getId()).header(HttpHeaders.AUTHORIZATION, "Bearer " + anaToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.clienteEmail").value("ana@duocuc.cl"));

        // Dispatcher & Admin see all orders including both Ana's and Bob's
        mockMvc.perform(get("/api/v1/pedidos/" + bobOrder.getId()).header(HttpHeaders.AUTHORIZATION, "Bearer " + dispatcherToken))
                .andExpect(status().isOk());
    }

    private void assertListStatus(String token, int expected) throws Exception {
        var request = get("/api/v1/pedidos");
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
