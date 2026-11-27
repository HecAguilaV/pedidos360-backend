package com.pedidos360.listener;

import com.pedidos360.config.RabbitMQConfig;
import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.service.EmailService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class OrderNotificationListener {

    private static final Logger log = LoggerFactory.getLogger(OrderNotificationListener.class);
    private static final int MAX_CACHED_ORDERS = 2000;

    private final EmailService emailService;
    private final Map<Long, OrdenCreadaEvent> orderContextByOrderId = new ConcurrentHashMap<>();

    public OrderNotificationListener(EmailService emailService) {
        this.emailService = emailService;
    }

    @RabbitListener(queues = RabbitMQConfig.NOTIFICATIONS_QUEUE)
    public void onOrderCreated(OrdenCreadaEvent event) {
        log.info("==> [RabbitMQ Listener] Mensaje de orden recibido en 'order-notifications'. Orden ID: {}, Cliente: {}, Estado: {}, Total: {}",
                event.orderId(), event.cliente(), event.estado(), event.total());

        if (event.orderId() != null) {
            if (orderContextByOrderId.size() >= MAX_CACHED_ORDERS) {
                orderContextByOrderId.clear();
            }
            orderContextByOrderId.put(event.orderId(), event);
        }

        boolean sent;
        if ("PENDIENTE_WEBPAY".equalsIgnoreCase(event.estado())) {
            sent = emailService.sendOrderPendingPaymentEmail(event);
        } else {
            sent = emailService.sendOrderReceiptEmail(event);
        }

        if (sent) {
            log.info("Notificacion por correo procesada exitosamente para la orden ID: {}", event.orderId());
        } else {
            log.warn("No se pudo completar el envio de correo para la orden ID: {}", event.orderId());
        }
    }

    public OrdenCreadaEvent getOrderContext(Long orderId) {
        return orderId != null ? orderContextByOrderId.get(orderId) : null;
    }

    public void clearOrderContext(Long orderId) {
        if (orderId != null) {
            orderContextByOrderId.remove(orderId);
        }
    }
}
