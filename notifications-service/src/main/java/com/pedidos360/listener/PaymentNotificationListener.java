package com.pedidos360.listener;

import com.pedidos360.config.RabbitMQConfig;
import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.event.PagoProcesadoEvent;
import com.pedidos360.service.EmailService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class PaymentNotificationListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentNotificationListener.class);

    private final EmailService emailService;
    private final OrderNotificationListener orderNotificationListener;

    public PaymentNotificationListener(
            EmailService emailService,
            OrderNotificationListener orderNotificationListener) {
        this.emailService = emailService;
        this.orderNotificationListener = orderNotificationListener;
    }

    @RabbitListener(queues = RabbitMQConfig.PAYMENT_NOTIFICATIONS_QUEUE)
    public void onPaymentProcessed(PagoProcesadoEvent event) {
        if (event == null || event.orderId() == null) {
            return;
        }

        OrdenCreadaEvent cachedOrder = orderNotificationListener.getOrderContext(event.orderId());
        String clientName = cachedOrder != null && cachedOrder.cliente() != null
                ? cachedOrder.cliente()
                : (event.cliente() != null ? event.cliente() : "Cliente Pedidos360");
        String recipient = cachedOrder != null && cachedOrder.clienteEmail() != null && !cachedOrder.clienteEmail().isBlank()
                ? cachedOrder.clienteEmail()
                : (event.cliente() != null && event.cliente().contains("@") ? event.cliente() : null);

        if (recipient == null || recipient.isBlank()) {
            log.info("[RABBITMQ P2P] Pago {} para Orden #{} sin destinatario de correo disponible; omitiendo envio.",
                    event.estado(), event.orderId());
            return;
        }

        List<OrdenCreadaEvent.ItemOrdenEvent> items = cachedOrder != null ? cachedOrder.items() : List.of();
        if ("APROBADO".equalsIgnoreCase(event.estado())) {
            boolean sent = emailService.sendPaymentConfirmedReceiptEmail(
                    event.orderId(),
                    clientName,
                    recipient,
                    event.monto(),
                    items,
                    event.codigoAutorizacion()
            );
            if (sent) {
                orderNotificationListener.clearOrderContext(event.orderId());
                log.info("[RABBITMQ P2P] Boleta electrónica PAGADO enviada para Orden #{} a {}", event.orderId(), recipient);
            }
        } else {
            emailService.sendPaymentRejectedEmail(
                    event.orderId(),
                    clientName,
                    recipient,
                    event.monto(),
                    items
            );
            log.info("[RABBITMQ P2P] Notificacion de pago rechazado enviada para Orden #{} a {}", event.orderId(), recipient);
        }
    }
}
