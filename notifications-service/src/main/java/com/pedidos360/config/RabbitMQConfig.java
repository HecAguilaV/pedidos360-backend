package com.pedidos360.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    public static final String ORDERS_EXCHANGE = "orders.exchange";
    public static final String ORDERS_DLX = "orders.dlx";
    public static final String NOTIFICATIONS_QUEUE = "order-notifications";
    public static final String NOTIFICATIONS_DLQ = "order-notifications.dlq";
    public static final String ROUTING_KEY_PATTERN = "orden.*";

    public static final String PAYMENTS_DIRECT_EXCHANGE = "payments.direct.exchange";
    public static final String PAYMENTS_DLX = "payments.dlx";
    public static final String PAYMENT_NOTIFICATIONS_QUEUE = "payment-notifications";
    public static final String PAYMENT_NOTIFICATIONS_DLQ = "payment-notifications.dlq";
    public static final String ROUTING_KEY_PAYMENT_PROCESSED = "pago.procesado";

    @Bean
    public TopicExchange ordersExchange() {
        return new TopicExchange(ORDERS_EXCHANGE, true, false);
    }

    @Bean
    public DirectExchange ordersDlx() {
        return new DirectExchange(ORDERS_DLX, true, false);
    }

    @Bean
    public DirectExchange paymentsDirectExchange() {
        return new DirectExchange(PAYMENTS_DIRECT_EXCHANGE, true, false);
    }

    @Bean
    public DirectExchange paymentsDlx() {
        return new DirectExchange(PAYMENTS_DLX, true, false);
    }

    @Bean
    public Queue notificationsQueue() {
        return QueueBuilder.durable(NOTIFICATIONS_QUEUE)
                .deadLetterExchange(ORDERS_DLX)
                .deadLetterRoutingKey(NOTIFICATIONS_DLQ)
                .build();
    }

    @Bean
    public Queue notificationsDlq() {
        return QueueBuilder.durable(NOTIFICATIONS_DLQ).build();
    }

    @Bean
    public Queue paymentNotificationsQueue() {
        return QueueBuilder.durable(PAYMENT_NOTIFICATIONS_QUEUE)
                .deadLetterExchange(PAYMENTS_DLX)
                .deadLetterRoutingKey(PAYMENT_NOTIFICATIONS_DLQ)
                .build();
    }

    @Bean
    public Queue paymentNotificationsDlq() {
        return QueueBuilder.durable(PAYMENT_NOTIFICATIONS_DLQ).build();
    }

    @Bean
    public Binding notificationsBinding(
            @Qualifier("notificationsQueue") Queue notificationsQueue,
            TopicExchange ordersExchange) {
        return BindingBuilder.bind(notificationsQueue).to(ordersExchange).with(ROUTING_KEY_PATTERN);
    }

    @Bean
    public Binding notificationsDlqBinding(
            @Qualifier("notificationsDlq") Queue notificationsDlq,
            @Qualifier("ordersDlx") DirectExchange ordersDlx) {
        return BindingBuilder.bind(notificationsDlq).to(ordersDlx).with(NOTIFICATIONS_DLQ);
    }

    @Bean
    public Binding paymentNotificationsBinding(
            @Qualifier("paymentNotificationsQueue") Queue paymentNotificationsQueue,
            @Qualifier("paymentsDirectExchange") DirectExchange paymentsDirectExchange) {
        return BindingBuilder.bind(paymentNotificationsQueue).to(paymentsDirectExchange).with(ROUTING_KEY_PAYMENT_PROCESSED);
    }

    @Bean
    public Binding paymentNotificationsDlqBinding(
            @Qualifier("paymentNotificationsDlq") Queue paymentNotificationsDlq,
            @Qualifier("paymentsDlx") DirectExchange paymentsDlx) {
        return BindingBuilder.bind(paymentNotificationsDlq).to(paymentsDlx).with(PAYMENT_NOTIFICATIONS_DLQ);
    }

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter jsonMessageConverter) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(jsonMessageConverter);
        factory.setDefaultRequeueRejected(false);
        return factory;
    }
}
