package com.pedidos360.listener;

import com.pedidos360.config.RabbitMQConfig;
import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.service.CuponesService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class OrderCouponRedemptionListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCouponRedemptionListener.class);

    private final CuponesService cuponesService;

    public OrderCouponRedemptionListener(CuponesService cuponesService) {
        this.cuponesService = cuponesService;
    }

    @RabbitListener(queues = RabbitMQConfig.COUPONS_QUEUE)
    public void procesarRedencionOrden(OrdenCreadaEvent event) {
        if (event == null || event.codigoCupon() == null || event.codigoCupon().isBlank()) {
            return;
        }
        log.info("Procesando redención RabbitMQ de cupón={} para orderId={}", event.codigoCupon(), event.orderId());
        cuponesService.registrarRedencionOrden(event);
    }
}
