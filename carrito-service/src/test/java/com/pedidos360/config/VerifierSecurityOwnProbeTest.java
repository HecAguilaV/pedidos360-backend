package com.pedidos360.config;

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
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.Jwt;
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
import java.util.Collection;
import java.util.Date;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:verifierprobe;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.database-platform=org.hibernate.dialect.H2Dialect",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.kafka.bootstrap-servers=127.0.0.1:1"
})
@AutoConfigureMockMvc
@ActiveProfiles("prod")
class VerifierSecurityOwnProbeTest {

    private static HttpServer jwksServer;
    private static RSAKey key;
    private static String azureIssuer;
    private static String cognitoIssuer;

    @Autowired private MockMvc mockMvc;
    @MockitoBean private RabbitTemplate rabbitTemplate;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) throws Exception {
        key = new RSAKeyGenerator(2048).keyID("verify-kid").generate();
        String jwks = new JWKSet(key.toPublicJWK()).toString();
        jwksServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        jwksServer.createContext("/", ex -> {
            byte[] b = jwks.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, b.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(b); }
        });
        jwksServer.start();
        String base = "http://127.0.0.1:" + jwksServer.getAddress().getPort();
        cognitoIssuer = base + "/us-east-1_RealPool";
        azureIssuer = base + "/tenant/v2.0";
        r.add("JWT_ISSUER", () -> azureIssuer);
        r.add("JWT_AUDIENCE", () -> " api://pedidos360-api , pedidos360-api ");
        r.add("COGNITO_ISSUER", () -> cognitoIssuer);
    }

    @AfterAll static void down() { if (jwksServer != null) jwksServer.stop(0); }

    @Test void P1_wrongAudienceEntraTokenIsRejected() throws Exception {
        String token = sign(new JWTClaimsSet.Builder().issuer(azureIssuer).subject("a")
                .audience("api://another-app")
                .expirationTime(Date.from(Instant.now().plusSeconds(600))).build());
        mockMvc.perform(get("/api/v1/carrito").header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isUnauthorized());
    }

    @Test void P2_rightAudienceWhitespaceCsvIsAccepted() throws Exception {
        String token = sign(new JWTClaimsSet.Builder().issuer(azureIssuer).subject("a")
                .audience("pedidos360-api")
                .expirationTime(Date.from(Instant.now().plusSeconds(600))).build());
        mockMvc.perform(get("/api/v1/carrito").header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk());
    }

    @Test void P3_exactDecoderErrors() throws Exception {
        SecurityConfig config = new SecurityConfig();
        ReflectionTestUtils.setField(config, "azureIssuer", azureIssuer);
        ReflectionTestUtils.setField(config, "jwtAudience", "api://pedidos360-api,pedidos360-api");
        ReflectionTestUtils.setField(config, "cognitoIssuer", cognitoIssuer);
        JwtDecoder decoder = config.jwtDecoder();
        String missingIss = sign(new JWTClaimsSet.Builder().subject("s")
                .expirationTime(Date.from(Instant.now().plusSeconds(600))).build());
        assertThatThrownBy(() -> decoder.decode(missingIss))
                .isInstanceOf(BadJwtException.class).hasMessage("Missing iss claim");
        String foreign = sign(new JWTClaimsSet.Builder()
                .issuer("https://cognito-idp.us-east-1.amazonaws.com/us-east-1_EvilPool").subject("s")
                .expirationTime(Date.from(Instant.now().plusSeconds(600))).build());
        assertThatThrownBy(() -> decoder.decode(foreign))
                .isInstanceOf(BadJwtException.class)
                .hasMessage("Untrusted token issuer: https://cognito-idp.us-east-1.amazonaws.com/us-east-1_EvilPool");
    }

    @Test void P4_scpScopesSurviveConverterChange() {
        Jwt jwt = Jwt.withTokenValue("t").header("alg", "RS256").subject("s")
                .claim("scp", "pedidos.read pedidos.write").build();
        Collection<GrantedAuthority> authorities =
                new SecurityConfig.CustomJwtGrantedAuthoritiesConverter().convert(jwt);
        assertThat(authorities).extracting(GrantedAuthority::getAuthority)
                .contains("SCOPE_pedidos.read", "SCOPE_pedidos.write");
    }

    private static String sign(JWTClaimsSet claims) throws Exception {
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.getKeyID()).build(), claims);
        jwt.sign(new RSASSASigner(key));
        return jwt.serialize();
    }
}
