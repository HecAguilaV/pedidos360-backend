package com.pedidos360.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Encapsulates RabbitMQ administrative operations (queues, exchanges, bindings, and queue telemetry)
 * separating AMQP broker management cleanly from REST controllers.
 */
@Service
public class RabbitAdminService {

    private static final Pattern SAFE_NAME = Pattern.compile("^[a-zA-Z0-9._-]+$");
    private static final Set<String> PROTECTED_QUEUES = Set.of(
            "stock-decrement", "stock-decrement.dlq",
            "order-cart-clear", "order-cart-clear.dlq",
            "order-notifications", "order-notifications.dlq",
            "order-shipping", "order-shipping.dlq",
            "order-payments", "order-payments.dlq",
            "order-payment-confirmed", "order-payment-confirmed.dlq"
    );
    private static final Set<String> PROTECTED_EXCHANGES = Set.of(
            "orders.exchange", "payments.direct.exchange", "orders.dlx", "payments.dlx"
    );

    private final AmqpAdmin amqpAdmin;
    private final String rabbitHost;
    private final int managementPort;
    private final String rabbitUser;
    private final String rabbitPass;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public RabbitAdminService(
            AmqpAdmin amqpAdmin,
            @Value("${spring.rabbitmq.host:localhost}") String rabbitHost,
            @Value("${pedidos360.rabbitmq.management-port:15672}") int managementPort,
            @Value("${spring.rabbitmq.username:guest}") String rabbitUser,
            @Value("${spring.rabbitmq.password:guest}") String rabbitPass,
            ObjectMapper objectMapper) {
        this.amqpAdmin = amqpAdmin;
        this.rabbitHost = rabbitHost;
        this.managementPort = managementPort;
        this.rabbitUser = rabbitUser;
        this.rabbitPass = rabbitPass;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();
    }

    public List<Map<String, Object>> listQueues() {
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
                List<Map<String, Object>> raw = objectMapper.readValue(response.body(), new TypeReference<>() {});
                return raw.stream()
                        .map(q -> Map.<String, Object>of(
                                "name", String.valueOf(q.getOrDefault("name", "")),
                                "messages_ready", q.getOrDefault("messages_ready", 0),
                                "messages_unacknowledged", q.getOrDefault("messages_unacknowledged", 0),
                                "consumers", q.getOrDefault("consumers", 0),
                                "state", String.valueOf(q.getOrDefault("state", "unknown"))
                        ))
                        .toList();
            }
            return List.of();
        } catch (Exception ex) {
            return List.of();
        }
    }

    public String createQueue(String name, boolean durable) {
        String clean = validateName(name, "cola");
        var queue = durable ? QueueBuilder.durable(clean).build() : QueueBuilder.nonDurable(clean).build();
        String declared = amqpAdmin.declareQueue(queue);
        return declared != null ? declared : clean;
    }

    public boolean deleteQueue(String name) {
        String clean = validateName(name, "cola");
        if (PROTECTED_QUEUES.contains(clean)) {
            throw new IllegalArgumentException("No se permite eliminar la cola operativa core: " + clean);
        }
        return amqpAdmin.deleteQueue(clean);
    }

    public String createExchange(String name, String type, boolean durable) {
        String clean = validateName(name, "exchange");
        String normalizedType = (type != null && !type.isBlank()) ? type.trim().toLowerCase(Locale.ROOT) : "direct";
        Exchange exchange = switch (normalizedType) {
            case "direct" -> new DirectExchange(clean, durable, false);
            case "topic" -> new TopicExchange(clean, durable, false);
            case "fanout" -> new FanoutExchange(clean, durable, false);
            default -> throw new IllegalArgumentException("Tipo de exchange no soportado (use direct, topic o fanout): " + type);
        };
        amqpAdmin.declareExchange(exchange);
        return normalizedType;
    }

    public boolean deleteExchange(String name) {
        String clean = validateName(name, "exchange");
        if (PROTECTED_EXCHANGES.contains(clean)) {
            throw new IllegalArgumentException("No se permite eliminar el exchange operativo core: " + clean);
        }
        return amqpAdmin.deleteExchange(clean);
    }

    public void createBinding(String queueName, String exchangeName, String routingKey) {
        String cleanQueue = validateName(queueName, "cola");
        String cleanExchange = validateName(exchangeName, "exchange");
        String key = routingKey != null ? routingKey.trim() : "";
        Binding binding = new Binding(cleanQueue, Binding.DestinationType.QUEUE, cleanExchange, key, null);
        amqpAdmin.declareBinding(binding);
    }

    private static String validateName(String name, String kind) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("El nombre de " + kind + " es obligatorio");
        }
        String clean = name.trim();
        if (clean.startsWith("amq.")) {
            throw new IllegalArgumentException("No se permite operar nombres reservados (amq.*): " + clean);
        }
        if (!SAFE_NAME.matcher(clean).matches()) {
            throw new IllegalArgumentException("Nombre de " + kind + " invalido (solo letras, numeros, ., _ o -)");
        }
        return clean;
    }
}
