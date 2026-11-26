package com.pedidos360.controller;

import com.pedidos360.service.RabbitAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Authenticated admin endpoint for RabbitMQ telemetry and AMQP CRUD (queues, exchanges, bindings).
 * Protected by SecurityConfig (/api/v1/pagos/ops/** -> hasAnyRole("Administrador", "ADMIN")).
 */
@RestController
@RequestMapping("/api/v1/pagos/ops/rabbitmq")
public class RabbitOpsController {

    private final RabbitAdminService rabbitAdminService;

    public RabbitOpsController(RabbitAdminService rabbitAdminService) {
        this.rabbitAdminService = rabbitAdminService;
    }

    @GetMapping("/queues")
    public ResponseEntity<List<Map<String, Object>>> listQueues() {
        return ResponseEntity.ok(rabbitAdminService.listQueues());
    }

    @PostMapping("/queues")
    public ResponseEntity<?> createQueue(@Valid @RequestBody CreateQueueRequest request) {
        try {
            boolean durable = request.durable() == null || request.durable();
            String declared = rabbitAdminService.createQueue(request.name(), durable);
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                    "status", "CREATED",
                    "name", declared,
                    "durable", durable
            ));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudo crear la cola RabbitMQ", "details", safeMessage(ex)));
        }
    }

    @DeleteMapping("/queues/{name}")
    public ResponseEntity<?> deleteQueue(@PathVariable("name") String name) {
        try {
            boolean deleted = rabbitAdminService.deleteQueue(name);
            return ResponseEntity.ok(Map.of(
                    "status", deleted ? "DELETED" : "NOT_FOUND",
                    "name", name.trim(),
                    "deleted", deleted
            ));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudo eliminar la cola RabbitMQ", "details", safeMessage(ex)));
        }
    }

    @PostMapping("/exchanges")
    public ResponseEntity<?> createExchange(@Valid @RequestBody CreateExchangeRequest request) {
        try {
            boolean durable = request.durable() == null || request.durable();
            String type = rabbitAdminService.createExchange(request.name(), request.type(), durable);
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                    "status", "CREATED",
                    "name", request.name().trim(),
                    "type", type,
                    "durable", durable
            ));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudo crear el exchange RabbitMQ", "details", safeMessage(ex)));
        }
    }

    @DeleteMapping("/exchanges/{name}")
    public ResponseEntity<?> deleteExchange(@PathVariable("name") String name) {
        try {
            boolean deleted = rabbitAdminService.deleteExchange(name);
            return ResponseEntity.ok(Map.of(
                    "status", deleted ? "DELETED" : "NOT_FOUND",
                    "name", name.trim(),
                    "deleted", deleted
            ));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudo eliminar el exchange RabbitMQ", "details", safeMessage(ex)));
        }
    }

    @PostMapping("/bindings")
    public ResponseEntity<?> createBinding(@Valid @RequestBody CreateBindingRequest request) {
        try {
            rabbitAdminService.createBinding(request.queueName(), request.exchangeName(), request.routingKey());
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                    "status", "BOUND",
                    "queueName", request.queueName().trim(),
                    "exchangeName", request.exchangeName().trim(),
                    "routingKey", request.routingKey() != null ? request.routingKey().trim() : ""
            ));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudo crear el binding RabbitMQ", "details", safeMessage(ex)));
        }
    }

    private static String safeMessage(Exception ex) {
        return (ex.getMessage() != null && !ex.getMessage().isBlank()) ? ex.getMessage() : ex.getClass().getSimpleName();
    }

    public record CreateQueueRequest(
            @NotBlank(message = "El nombre de la cola es obligatorio") String name,
            Boolean durable
    ) {}

    public record CreateExchangeRequest(
            @NotBlank(message = "El nombre del exchange es obligatorio") String name,
            @NotBlank(message = "El tipo del exchange es obligatorio (direct, topic o fanout)") String type,
            Boolean durable
    ) {}

    public record CreateBindingRequest(
            @NotBlank(message = "El nombre de la cola es obligatorio") String queueName,
            @NotBlank(message = "El nombre del exchange es obligatorio") String exchangeName,
            String routingKey
    ) {}
}
