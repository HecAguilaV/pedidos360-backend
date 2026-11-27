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
import com.pedidos360.model.Producto;
import com.pedidos360.repository.ProductoRepository;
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
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Real prod-profile filter chain: RS256 tokens signed locally and verified against a live JWKS HTTP endpoint.
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:productossec;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.kafka.bootstrap-servers=127.0.0.1:1"
})
@AutoConfigureMockMvc
@ActiveProfiles("prod")
class ProductoSecurityProdIntegrationTest {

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
    private ProductoRepository productoRepository;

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
    void shouldRejectForgedForeignExpiredAndWrongAudienceTokensWith401NeverAnd500() throws Exception {
        String createUrl = "/api/v1/productos";
        String body = productJson("PROD-SEC-401");

        mockMvc.perform(post(createUrl).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isUnauthorized());
        // Attacker-owned Cognito pool with self-assigned ADMIN group (old wildcard trusted any pool)
        assertCreateStatus(sign(trustedKey, base(FOREIGN_POOL, "hacker").claim("cognito:groups", List.of("ADMIN"))), body, 401);
        // Legit issuer but signature from a key that is not in the JWKS
        assertCreateStatus(sign(attackerKey, base(cognitoIssuer, "forger").claim("cognito:groups", List.of("ADMIN"))), body, 401);
        // Expired admin token
        assertCreateStatus(sign(trustedKey, new JWTClaimsSet.Builder().issuer(cognitoIssuer).subject("old-admin")
                .claim("cognito:groups", List.of("ADMIN"))
                .expirationTime(Date.from(Instant.now().minusSeconds(300)))), body, 401);
        // Entra ID admin token minted for another API (audience confusion)
        assertCreateStatus(sign(trustedKey, base(azureIssuer, "azure-admin").audience("api://otra-app")
                .claim("roles", List.of("Administrador"))), body, 401);
        assertCreateStatus(sign(trustedKey, base(azureIssuer, "azure-admin").claim("roles", List.of("Administrador"))), body, 401);

        assertThat(productoRepository.findByCodigo("PROD-SEC-401")).isEmpty();
    }

    @Test
    void shouldKeepCatalogPublicAndRestrictMutationsToNormalizedAdmins() throws Exception {
        Producto laptop = productoRepository.findByCodigo("PROD-001").orElseThrow();
        String customer = sign(trustedKey, base(cognitoIssuer, "customer-1"));

        // Public storefront: catalog and anonymous view tracking (Kafka down -> still 202)
        mockMvc.perform(get("/api/v1/productos")).andExpect(status().isOk());
        mockMvc.perform(post("/api/v1/productos/" + laptop.getId() + "/vista")).andExpect(status().isAccepted());

        // ROLE_Usuario cannot create, delete, or stop RabbitMQ listeners
        assertCreateStatus(customer, productJson("PROD-SEC-USR"), 403);
        mockMvc.perform(delete("/api/v1/productos/" + laptop.getId()).header(HttpHeaders.AUTHORIZATION, "Bearer " + customer))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/api/v1/productos/ops/listener/stop").header(HttpHeaders.AUTHORIZATION, "Bearer " + customer))
                .andExpect(status().isForbidden());
        assertThat(productoRepository.findById(laptop.getId())).isPresent();
        assertThat(productoRepository.findByCodigo("PROD-SEC-USR")).isEmpty();

        // Lowercase Cognito group "administrador" and Entra admin with the right audience can create
        assertCreateStatus(sign(trustedKey, base(cognitoIssuer, "cog-admin").claim("cognito:groups", List.of("administrador"))),
                productJson("PROD-SEC-COG"), 201);
        assertCreateStatus(sign(trustedKey, base(azureIssuer, "azure-admin").audience(AUDIENCE)
                .claim("roles", List.of("Administrador"))), productJson("PROD-SEC-AZ"), 201);
        assertThat(productoRepository.findByCodigo("PROD-SEC-COG")).isPresent();
        assertThat(productoRepository.findByCodigo("PROD-SEC-AZ")).isPresent();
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
    void shouldAllowOnlyAdminsToUpdateProductAndAdjustStockWithoutGoingNegative() throws Exception {
        Producto item = productoRepository.findByCodigo("PROD-001").orElseThrow();
        String customer = sign(trustedKey, base(cognitoIssuer, "customer-1"));
        String admin = sign(trustedKey, base(azureIssuer, "azure-admin").audience(AUDIENCE)
                .claim("roles", List.of("Administrador")));

        // Customer cannot adjust stock or edit product -> 403 Forbidden
        mockMvc.perform(put("/api/v1/productos/" + item.getId() + "/stock")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + customer)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delta\":5}"))
                .andExpect(status().isForbidden());

        // Admin sets stock to 0, then increments (+3) and decrements (-1), and rejects negative (-10)
        mockMvc.perform(put("/api/v1/productos/" + item.getId() + "/stock")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + admin)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"stock\":0}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.stock").value(0));

        mockMvc.perform(put("/api/v1/productos/" + item.getId() + "/stock")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + admin)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delta\":3}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.stock").value(3));

        mockMvc.perform(put("/api/v1/productos/" + item.getId() + "/stock")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + admin)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delta\":-1}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.stock").value(2));

        mockMvc.perform(put("/api/v1/productos/" + item.getId() + "/stock")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + admin)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delta\":-10}"))
                .andExpect(status().isBadRequest());

        // Admin updates full product details
        mockMvc.perform(put("/api/v1/productos/" + item.getId())
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + admin)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"codigo\":\"PROD-001\",\"nombre\":\"Laptop Pro Actualizada\",\"descripcion\":\"Reposición interna\",\"precio\":1399990,\"stock\":12}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nombre").value("Laptop Pro Actualizada"))
                .andExpect(jsonPath("$.stock").value(12));
    }

    private void assertCreateStatus(String token, String body, int expected) throws Exception {
        mockMvc.perform(post("/api/v1/productos")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().is(expected));
    }

    private static String productJson(String codigo) {
        return "{\"codigo\":\"" + codigo + "\",\"nombre\":\"Router WiFi 7\",\"descripcion\":\"Tri-band\",\"precio\":249990,\"stock\":5}";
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
