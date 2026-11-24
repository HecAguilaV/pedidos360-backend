package com.pedidos360.service;

import com.pedidos360.event.ClickstreamInteractionEvent;
import com.pedidos360.event.OrdenCreadaEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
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

    public void publishOrderPurchases(OrdenCreadaEvent orderEvent) {
        if (orderEvent == null) {
            return;
        }
        String clientId = (orderEvent.clienteEmail() != null && !orderEvent.clienteEmail().isBlank())
                ? orderEvent.clienteEmail().trim()
                : ((orderEvent.cliente() != null && !orderEvent.cliente().isBlank()) ? orderEvent.cliente().trim() : "guest");

        List<OrdenCreadaEvent.ItemOrdenEvent> items = orderEvent.items();
        if (items == null || items.isEmpty()) {
            return;
        }

        long baseTs = System.currentTimeMillis();
        for (int i = 0; i < items.size(); i++) {
            OrdenCreadaEvent.ItemOrdenEvent item = items.get(i);
            if (item.productCode() == null || item.productCode().isBlank()) {
                continue;
            }
            String itemId = item.productCode().trim();
            String itemName = (item.productName() != null && !item.productName().isBlank())
                    ? item.productName().trim()
                    : itemId;

            ClickstreamInteractionEvent evt = new ClickstreamInteractionEvent(
                    clientId,
                    itemId,
                    itemName,
                    inferCategory(itemName),
                    "purchase",
                    3.0,
                    baseTs + i
            );

            try {
                kafkaTemplate.send(interactionsTopic, clientId, evt)
                        .whenComplete((res, ex) -> {
                            if (ex != null) {
                                log.debug("[KAFKA CLICKSTREAM] Fallo envio asincrono purchase de {}: {}", itemId, ex.getMessage());
                            }
                        });
            } catch (Exception ex) {
                log.debug("[KAFKA CLICKSTREAM] No se pudo encolar evento purchase de {}: {}", itemId, ex.getMessage());
            }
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
