package com.pedidos360.analytics.controller;

import com.pedidos360.analytics.service.KafkaAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/kafka/admin")
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;

    public KafkaAdminController(KafkaAdminService kafkaAdminService) {
        this.kafkaAdminService = kafkaAdminService;
    }

    @GetMapping("/topics")
    public ResponseEntity<?> listTopics() {
        try {
            List<Map<String, Object>> topics = kafkaAdminService.listTopics();
            return ResponseEntity.ok(topics);
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudieron listar los topicos Kafka", "details", safeErrorMessage(ex)));
        }
    }

    @PostMapping("/topics")
    public ResponseEntity<?> createTopic(@Valid @RequestBody CreateTopicRequest request) {
        String topicName = request.name().trim();
        if (topicName.startsWith("__")) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "No se permite crear topicos internos reservados (__)"));
        }
        try {
            int partitions = request.partitions() != null ? request.partitions() : 3;
            short replicationFactor = request.replicationFactor() != null ? request.replicationFactor() : 1;
            kafkaAdminService.createTopic(topicName, partitions, replicationFactor, request.retentionMs());
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                    "status", "CREATED",
                    "name", topicName,
                    "partitions", partitions,
                    "replicationFactor", replicationFactor
            ));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("error", "No se pudo crear el topico Kafka", "details", safeErrorMessage(ex)));
        }
    }

    @PutMapping("/topics/{name}")
    public ResponseEntity<?> updateTopic(
            @PathVariable("name") String name,
            @Valid @RequestBody UpdateTopicRequest request) {
        String topicName = name.trim();
        if (topicName.startsWith("__")) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "No se permite modificar topicos internos reservados (__)"));
        }
        try {
            kafkaAdminService.updateTopicConfig(
                    topicName,
                    request.partitions(),
                    request.retentionMs(),
                    request.cleanupPolicy()
            );
            return ResponseEntity.ok(Map.of(
                    "status", "UPDATED",
                    "name", topicName
            ));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("error", "No se pudo actualizar el topico Kafka", "details", safeErrorMessage(ex)));
        }
    }

    @DeleteMapping("/topics/{name}")
    public ResponseEntity<?> deleteTopic(@PathVariable("name") String name) {
        String topicName = name.trim();
        if (topicName.startsWith("__")) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "No se permite eliminar topicos internos reservados (__)"));
        }
        try {
            kafkaAdminService.deleteTopic(topicName);
            return ResponseEntity.ok(Map.of(
                    "status", "DELETED",
                    "name", topicName
            ));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("error", "No se pudo eliminar el topico Kafka", "details", safeErrorMessage(ex)));
        }
    }

    @GetMapping("/consumer-groups")
    public ResponseEntity<?> listConsumerGroups() {
        try {
            List<Map<String, Object>> groups = kafkaAdminService.listConsumerGroups();
            return ResponseEntity.ok(groups);
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudieron inspeccionar los consumer groups", "details", safeErrorMessage(ex)));
        }
    }

    @GetMapping("/dlt/{topic}")
    public ResponseEntity<?> inspectDlt(
            @PathVariable("topic") String topic,
            @RequestParam(name = "limit", defaultValue = "20") int limit) {
        try {
            return ResponseEntity.ok(kafkaAdminService.inspectDltMessages(topic, limit));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", safeErrorMessage(ex)));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudo consultar el topico DLT", "details", safeErrorMessage(ex)));
        }
    }

    @PostMapping("/dlt/{topic}/reprocess")
    public ResponseEntity<?> reprocessDlt(
            @PathVariable("topic") String topic,
            @RequestParam(name = "limit", defaultValue = "20") int limit) {
        try {
            return ResponseEntity.ok(kafkaAdminService.reprocessDltMessages(topic, limit));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", safeErrorMessage(ex)));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "No se pudo reprocesar el topico DLT", "details", safeErrorMessage(ex)));
        }
    }

    private static String safeErrorMessage(Exception ex) {
        return (ex.getMessage() != null && !ex.getMessage().isBlank())
                ? ex.getMessage()
                : ex.getClass().getSimpleName();
    }

    public record CreateTopicRequest(
            @NotBlank(message = "El nombre del topico es obligatorio") String name,
            @Min(1) @Max(64) Integer partitions,
            @Min(1) @Max(5) Short replicationFactor,
            String retentionMs
    ) {
    }

    public record UpdateTopicRequest(
            @Min(1) @Max(64) Integer partitions,
            String retentionMs,
            String cleanupPolicy
    ) {
    }
}
