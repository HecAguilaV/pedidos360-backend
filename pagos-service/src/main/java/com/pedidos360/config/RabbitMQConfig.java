package com.pedidos360.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    public static final String ORDERS_DLX = "orders.dlx";
    public static final String PAYMENTS_DLX = "payments.dlx";

    @Value("${rabbitmq.exchange.orders:orders.exchange}")
    private String ordersExchange;

    @Value("${rabbitmq.exchange.payments-direct:payments.direct.exchange}")
    private String paymentsDirectExchange;

    @Value("${rabbitmq.queue.payments:order-payments}")
    private String paymentsQueue;

    @Value("${rabbitmq.queue.payment-confirmed:order-payment-confirmed}")
    private String paymentConfirmedQueue;

    @Value("${rabbitmq.routing.order-created:orden.creada}")
    private String orderCreatedRoutingKey;

    @Value("${rabbitmq.routing.payment-processed:pago.procesado}")
    private String paymentProcessedRoutingKey;

    @Bean
    public TopicExchange ordersExchange() {
        return new TopicExchange(ordersExchange, true, false);
    }

    @Bean
    public DirectExchange paymentsDirectExchange() {
        return new DirectExchange(paymentsDirectExchange, true, false);
    }

    @Bean
    public DirectExchange ordersDlx() {
        return new DirectExchange(ORDERS_DLX, true, false);
    }

    @Bean
    public DirectExchange paymentsDlx() {
        return new DirectExchange(PAYMENTS_DLX, true, false);
    }

    @Bean
    public Queue paymentsQueue() {
        return QueueBuilder.durable(paymentsQueue)
                .deadLetterExchange(ORDERS_DLX)
                .deadLetterRoutingKey(paymentsQueue + ".dlq")
                .build();
    }

    @Bean
    public Queue paymentsDlq() {
        return QueueBuilder.durable(paymentsQueue + ".dlq").build();
    }

    @Bean
    public Queue paymentConfirmedQueue() {
        return QueueBuilder.durable(paymentConfirmedQueue)
                .deadLetterExchange(PAYMENTS_DLX)
                .deadLetterRoutingKey(paymentConfirmedQueue + ".dlq")
                .build();
    }

    @Bean
    public Queue paymentConfirmedDlq() {
        return QueueBuilder.durable(paymentConfirmedQueue + ".dlq").build();
    }

    @Bean
    public Binding paymentsBinding(
            @Qualifier("paymentsQueue") Queue paymentsQueue,
            TopicExchange ordersExchange) {
        return BindingBuilder.bind(paymentsQueue).to(ordersExchange).with(orderCreatedRoutingKey);
    }

    @Bean
    public Binding paymentsDlqBinding(
            @Qualifier("paymentsDlq") Queue paymentsDlq,
            @Qualifier("ordersDlx") DirectExchange ordersDlx) {
        return BindingBuilder.bind(paymentsDlq).to(ordersDlx).with(paymentsQueue + ".dlq");
    }

    @Bean
    public Binding paymentConfirmedBinding(
            @Qualifier("paymentConfirmedQueue") Queue paymentConfirmedQueue,
            @Qualifier("paymentsDirectExchange") DirectExchange paymentsDirectExchange) {
        return BindingBuilder.bind(paymentConfirmedQueue).to(paymentsDirectExchange).with(paymentProcessedRoutingKey);
    }

    @Bean
    public Binding paymentConfirmedDlqBinding(
            @Qualifier("paymentConfirmedDlq") Queue paymentConfirmedDlq,
            @Qualifier("paymentsDlx") DirectExchange paymentsDlx) {
        return BindingBuilder.bind(paymentConfirmedDlq).to(paymentsDlx).with(paymentConfirmedQueue + ".dlq");
    }

    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter());
        return template;
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter());
        factory.setDefaultRequeueRejected(false);
        return factory;
    }
}
