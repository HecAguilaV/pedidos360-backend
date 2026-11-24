package com.lambda.validador;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.jwk.source.JWKSourceBuilder;
import com.nimbusds.jose.proc.JWSKeySelector;
import com.nimbusds.jose.proc.JWSVerificationKeySelector;
import com.nimbusds.jose.proc.SecurityContext;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.nimbusds.jwt.proc.ConfigurableJWTProcessor;
import com.nimbusds.jwt.proc.DefaultJWTProcessor;

import java.net.URI;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

import com.nimbusds.jwt.proc.DefaultJWTClaimsVerifier;

/**
 * AWS API Gateway HTTP API (Payload Format v2.0) Lambda Authorizer.
 * Handler: com.lambda.validador.AuthorizerHandler::handleRequest
 * Validates RS256 JWT tokens emitted by either Microsoft Azure Entra ID or AWS Cognito.
 *
 * Environment variables:
 *   JWT_ISSUER     exact Entra ID issuer (https://login.microsoftonline.com/TENANT_ID/v2.0)
 *   JWT_AUDIENCE   optional CSV of accepted Entra ID audiences (api://CLIENT_ID,CLIENT_ID)
 *   COGNITO_ISSUER exact Cognito issuer (https://cognito-idp.REGION.amazonaws.com/POOL_ID)
 * Only these exact issuers are trusted. Tokens from any other Cognito user pool are rejected,
 * because anyone can create a pool and self-assign "cognito:groups" such as ADMIN.
 */
public class AuthorizerHandler {

    private static final String DEFAULT_AZURE_ISSUER = "";

    private final String azureIssuer;
    private final String cognitoIssuer;
    private final Set<String> azureAudiences;
    private final ConcurrentMap<String, JWKSource<SecurityContext>> jwkSources = new ConcurrentHashMap<>();

    public AuthorizerHandler() {
        this(
                getenvOrDefault("JWT_ISSUER", DEFAULT_AZURE_ISSUER),
                getenvOrDefault("COGNITO_ISSUER", ""),
                getenvOrDefault("JWT_AUDIENCE", "")
        );
    }

    public AuthorizerHandler(String azureIssuer, String cognitoIssuer) {
        this(azureIssuer, cognitoIssuer, "");
    }

    public AuthorizerHandler(String azureIssuer, String cognitoIssuer, String azureAudienceCsv) {
        this.azureIssuer = azureIssuer != null ? azureIssuer.trim() : DEFAULT_AZURE_ISSUER;
        this.cognitoIssuer = cognitoIssuer != null ? cognitoIssuer.trim() : "";
        this.azureAudiences = azureAudienceCsv == null ? Set.of() : Arrays.stream(azureAudienceCsv.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
    }

    public void registerJwkSourceForTesting(String issuer, JWKSource<SecurityContext> jwkSource) {
        jwkSources.put(issuer, jwkSource);
    }

    public Map<String, Object> handleRequest(Map<String, Object> event) {
        try {
            String rawToken = extractBearerToken(event);
            if (rawToken == null || rawToken.isBlank()) {
                return unauthorizedResponse("Missing Authorization Bearer token");
            }

            SignedJWT signedJWT = SignedJWT.parse(rawToken);
            JWTClaimsSet unverifiedClaims = signedJWT.getJWTClaimsSet();
            String tokenIssuer = unverifiedClaims.getIssuer();
            if (tokenIssuer == null || tokenIssuer.isBlank()) {
                return unauthorizedResponse("Missing iss claim");
            }

            if (!isAllowedIssuer(tokenIssuer)) {
                return unauthorizedResponse("Untrusted token issuer: " + tokenIssuer);
            }

            JWKSource<SecurityContext> jwkSource = jwkSources.computeIfAbsent(tokenIssuer, this::createRemoteJwkSource);
            ConfigurableJWTProcessor<SecurityContext> jwtProcessor = new DefaultJWTProcessor<>();
            JWSKeySelector<SecurityContext> keySelector =
                    new JWSVerificationKeySelector<>(JWSAlgorithm.RS256, jwkSource);
            jwtProcessor.setJWSKeySelector(keySelector);

            boolean isAzureToken = !azureIssuer.isBlank() && tokenIssuer.equalsIgnoreCase(azureIssuer);
            // Audience is enforced for Entra ID only: Cognito access tokens carry client_id, not aud.
            Set<String> acceptedAudiences = (isAzureToken && !azureAudiences.isEmpty())
                    ? new HashSet<>(azureAudiences)
                    : null;
            jwtProcessor.setJWTClaimsSetVerifier(new DefaultJWTClaimsVerifier<>(
                    acceptedAudiences,
                    new JWTClaimsSet.Builder().issuer(tokenIssuer).build(),
                    Set.of("exp"),
                    null
            ));

            JWTClaimsSet verifiedClaims;
            try {
                verifiedClaims = jwtProcessor.process(signedJWT, null);
            } catch (com.nimbusds.jwt.proc.BadJWTException badClaims) {
                return unauthorizedResponse("Invalid token claims: " + badClaims.getMessage());
            }

            Date now = new Date();
            Date exp = verifiedClaims.getExpirationTime();
            if (exp == null || exp.before(now)) {
                return unauthorizedResponse("Token expired");
            }

            String provider = isAzureToken ? "AZURE_ENTRA" : "AWS_COGNITO";
            String subject = verifiedClaims.getSubject() != null ? verifiedClaims.getSubject() : "unknown";
            String email = extractEmail(verifiedClaims);
            String role = extractPrimaryRole(verifiedClaims);

            Map<String, Object> context = new HashMap<>();
            context.put("provider", provider);
            context.put("sub", subject);
            context.put("email", email);
            context.put("role", role);
            context.put("issuer", tokenIssuer);

            Map<String, Object> response = new HashMap<>();
            response.put("isAuthorized", true);
            response.put("context", context);
            return response;
        } catch (Exception e) {
            return unauthorizedResponse("Token validation error: " + e.getMessage());
        }
    }

    private boolean isAllowedIssuer(String tokenIssuer) {
        if (!azureIssuer.isBlank() && tokenIssuer.equalsIgnoreCase(azureIssuer)) {
            return true;
        }
        return !cognitoIssuer.isBlank() && tokenIssuer.equalsIgnoreCase(cognitoIssuer);
    }

    private JWKSource<SecurityContext> createRemoteJwkSource(String issuer) {
        try {
            String normalized = issuer.endsWith("/") ? issuer.substring(0, issuer.length() - 1) : issuer;
            String jwksUrl;
            if (normalized.contains("login.microsoftonline.com")) {
                String base = normalized.endsWith("/v2.0")
                        ? normalized.substring(0, normalized.length() - 5)
                        : normalized;
                jwksUrl = base + "/discovery/v2.0/keys";
            } else {
                jwksUrl = normalized + "/.well-known/jwks.json";
            }
            return JWKSourceBuilder.create(URI.create(jwksUrl).toURL()).build();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to build JWKSource for issuer " + issuer, e);
        }
    }

    @SuppressWarnings("unchecked")
    private String extractBearerToken(Map<String, Object> event) {
        if (event == null) {
            return null;
        }
        Object headersObj = event.get("headers");
        if (headersObj instanceof Map<?, ?> headers) {
            for (Map.Entry<?, ?> entry : headers.entrySet()) {
                if (entry.getKey() != null && "authorization".equalsIgnoreCase(entry.getKey().toString())) {
                    String val = entry.getValue() != null ? entry.getValue().toString().trim() : "";
                    if (val.regionMatches(true, 0, "Bearer ", 0, 7)) {
                        return val.substring(7).trim();
                    }
                    return val;
                }
            }
        }
        Object identitySourceObj = event.get("identitySource");
        if (identitySourceObj instanceof List<?> list && !list.isEmpty() && list.get(0) != null) {
            String val = list.get(0).toString().trim();
            if (val.regionMatches(true, 0, "Bearer ", 0, 7)) {
                return val.substring(7).trim();
            }
            return val;
        }
        return null;
    }

    private String extractEmail(JWTClaimsSet claims) {
        for (String key : List.of("preferred_username", "email", "upn", "cognito:username")) {
            Object val = claims.getClaim(key);
            if (val != null && !val.toString().isBlank()) {
                return val.toString();
            }
        }
        return "";
    }

    @SuppressWarnings("unchecked")
    private String extractPrimaryRole(JWTClaimsSet claims) {
        Object rolesObj = claims.getClaim("roles");
        if (rolesObj instanceof List<?> roles && !roles.isEmpty() && roles.get(0) != null) {
            return roles.get(0).toString();
        }
        Object groupsObj = claims.getClaim("cognito:groups");
        if (groupsObj instanceof List<?> groups && !groups.isEmpty() && groups.get(0) != null) {
            return groups.get(0).toString();
        }
        return "Usuario";
    }

    private Map<String, Object> unauthorizedResponse(String reason) {
        Map<String, Object> response = new HashMap<>();
        response.put("isAuthorized", false);
        response.put("context", Map.of("error", reason));
        return response;
    }

    private static String getenvOrDefault(String name, String defaultValue) {
        String val = System.getenv(name);
        return (val != null && !val.isBlank()) ? val : defaultValue;
    }
}
