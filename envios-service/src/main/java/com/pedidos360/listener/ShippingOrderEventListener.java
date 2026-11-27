package com.pedidos360.listener;

import com.pedidos360.config.RabbitMQConfig;
import com.pedidos360.domain.Envio;
import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.repository.EnvioRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Component
public class ShippingOrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(ShippingOrderEventListener.class);
    private static final List<String> NATIONAL_ADDRESSES = List.of(
            "Av. Diego Portales 540, Puerto Montt, Los Lagos",
            "Av. Costanera 1280, Puerto Montt, Los Lagos",
            "Av. Egaña 651, Puerto Montt, Los Lagos",
            "Calle Picarte 890, Valdivia, Los Ríos",
            "Av. Mackenna 1040, Osorno, Los Lagos",
            "Av. O'Higgins 420, Concepción, Biobío",
            "Av. Alemania 671, Temuco, La Araucanía",
            "Av. Libertad 1150, Viña del Mar, Valparaíso"
    );

    private final EnvioRepository envioRepository;

    public ShippingOrderEventListener(EnvioRepository envioRepository) {
        this.envioRepository = envioRepository;
    }

    @RabbitListener(queues = RabbitMQConfig.SHIPPING_QUEUE)
    @Transactional
    public void onOrderCreated(OrdenCreadaEvent event) {
        log.info("==> [RabbitMQ Listener] Evento 'orden.creada' recibido en 'shipping-dispatch'. Orden ID: {}", event.orderId());

        if (envioRepository.findByOrderId(event.orderId()).isPresent()) {
            log.info("La orden ID: {} ya cuenta con guia de despacho generada previamente.", event.orderId());
            return;
        }

        String trackingNumber = String.format("TRACK-2026-%05d", event.orderId());
        LocalDateTime despacho = LocalDateTime.now();
        LocalDateTime entregaEstimada = despacho.plusDays(2);
        String direccion = resolveAddressForOrder(event.orderId());

        Envio envio = new Envio(
                event.orderId(),
                trackingNumber,
                event.cliente(),
                event.clienteEmail(),
                direccion,
                "PREPARANDO_PAQUETE",
                "Pedidos360 Express",
                despacho,
                entregaEstimada
        );

        Envio guardado = envioRepository.save(envio);

        log.info("GUIA DE DESPACHO GENERADA EXITOSAMENTE [Orden #{}]: Guia = '{}', Destinatario = '{}', Estado = '{}', Entrega Estimada = {}",
                guardado.getOrderId(), guardado.getNumeroGuia(), guardado.getDestinatario(), guardado.getEstado(), guardado.getFechaEstimadaEntrega());
    }

    static String resolveAddressForOrder(Long orderId) {
        int index = orderId != null ? (int) (Math.abs(orderId) % NATIONAL_ADDRESSES.size()) : 0;
        return NATIONAL_ADDRESSES.get(index);
    }
}
