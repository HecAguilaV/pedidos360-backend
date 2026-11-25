package com.pedidos360.controller;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * Authenticated admin proxy for RabbitMQ Management queue telemetry.
 * Protected by SecurityConfig (/api/v1/pagos/ops/** -> hasAnyRole("Administrador", "ADMIN"))
 * so RabbitMQ credentials never leave the private Docker network or sit in Nginx.
 */
@RestController
@RequestMapping("/api/v1/pagos/ops/rabbitmq")
public class RabbitOpsController {

    private final String rabbitHost;
    private final int managementPort;
    private final String rabbitUser;
    private final String rabbitPass;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public RabbitOpsController(
            @Value("${spring.rabbitmq.host:localhost}") String rabbitHost,
            @Value("${pedidos360.rabbitmq.management-port:15672}") int managementPort,
            @Value("${spring.rabbitmq.username:guest}") String rabbitUser,
            @Value("${spring.rabbitmq.password:guest}") String rabbitPass,
            ObjectMapper objectMapper) {
        this.rabbitHost = rabbitHost;
        this.managementPort = managementPort;
        this.rabbitUser = rabbitUser;
        this.rabbitPass = rabbitPass;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();
    }

    @GetMapping("/queues")
    public ResponseEntity<List<Map<String, Object>>> listQueues() {
        try {
            String creds = Base64.getEncoder().encodeToString(
                    (rabbitUser + ":" + rabbitPass).getBytes(StandardCharsets.UTF_8)
            );
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("http://" + rabbitHost + ":" + managementPort + "/api/queues"))
                    .timeout(Duration.ofSeconds(3))
                    .header("Authorization", "Basic " + creds)
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                List<Map<String, Object>> raw = objectMapper.readValue(
                        response.body(), new TypeReference<>() {}
                );
                List<Map<String, Object>> sanitized = raw.stream()
                        .map(q -> Map.<String, Object>of(
                                "name", String.valueOf(q.getOrDefault("name", "")),
                                "messages_ready", q.getOrDefault("messages_ready", 0),
                                "messages_unacknowledged", q.getOrDefault("messages_unacknowledged", 0),
                                "consumers", q.getOrDefault("consumers", 0),
                                "state", String.valueOf(q.getOrDefault("state", "unknown"))
                        ))
                        .toList();
                return ResponseEntity.ok(sanitized);
            }
            return ResponseEntity.ok(List.of());
        } catch (Exception ex) {
            return ResponseEntity.ok(List.of());
        }
    }
}
