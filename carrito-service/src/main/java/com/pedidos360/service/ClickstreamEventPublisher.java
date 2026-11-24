package com.pedidos360.service;

import com.pedidos360.event.ClickstreamInteractionEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Locale;

@Service
public class ClickstreamEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(ClickstreamEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${pedidos360.kafka.topics.interactions:interacciones-user}")
    private String interactionsTopic = "interacciones-user";

    public ClickstreamEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishCartInteraction(String userId, String productCode, String productName) {
        if (productCode == null || productCode.isBlank()) {
            return;
        }
        String resolvedUser = (userId != null && !userId.isBlank()) ? userId.trim() : "default-user";
        String resolvedName = (productName != null && !productName.isBlank()) ? productName.trim() : productCode.trim();

        ClickstreamInteractionEvent event = new ClickstreamInteractionEvent(
                resolvedUser,
                productCode.trim(),
                resolvedName,
                inferCategory(resolvedName),
                "cart",
                2.0,
                System.currentTimeMillis()
        );

        try {
            kafkaTemplate.send(interactionsTopic, resolvedUser, event)
                    .whenComplete((res, ex) -> {
                        if (ex != null) {
                            log.debug("[KAFKA CLICKSTREAM] Fallo envio asincrono cart de {}: {}", productCode, ex.getMessage());
                        }
                    });
        } catch (Exception ex) {
            log.debug("[KAFKA CLICKSTREAM] No se pudo encolar evento cart de {}: {}", productCode, ex.getMessage());
        }
    }

    private static final java.util.regex.Pattern WORD_PC = java.util.regex.Pattern.compile("\\bpc\\b");
    private static final java.util.regex.Pattern WORD_RAM = java.util.regex.Pattern.compile("\\bram\\b");
    private static final java.util.regex.Pattern WORD_SSD = java.util.regex.Pattern.compile("\\bssd\\b");

    public static String inferCategory(String name) {
        String text = (name != null ? name : "").toLowerCase(Locale.ROOT);
        if (text.contains("laptop") || text.contains("notebook") || text.contains("macbook")
                || text.contains("computador") || text.contains("thinkpad") || text.contains("latitude")
                || WORD_PC.matcher(text).find()) {
            return "Computadores";
        }
        if (text.contains("monitor") || text.contains("pantalla") || text.contains("ultrawide")) {
            return "Monitores";
        }
        if (text.contains("mouse") || text.contains("teclado") || text.contains("auricular")
                || text.contains("headset") || text.contains("webcam")) {
            return "Perifericos";
        }
        if (WORD_SSD.matcher(text).find() || text.contains("nvme") || text.contains("disco")
                || WORD_RAM.matcher(text).find()) {
            return "Almacenamiento";
        }
        if (text.contains("router") || text.contains("switch") || text.contains("wifi")) {
            return "Redes";
        }
        return "Hardware";
    }
}
