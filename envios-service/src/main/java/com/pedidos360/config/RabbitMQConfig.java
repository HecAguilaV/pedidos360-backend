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
    public static final String SHIPPING_QUEUE = "shipping-dispatch";
    public static final String SHIPPING_DLQ = "shipping-dispatch.dlq";
    public static final String ROUTING_KEY_PATTERN = "orden.*";

    @Bean
    public TopicExchange ordersExchange() {
        return new TopicExchange(ORDERS_EXCHANGE, true, false);
    }

    @Bean
    public DirectExchange ordersDlx() {
        return new DirectExchange(ORDERS_DLX, true, false);
    }

    @Bean
    public Queue shippingQueue() {
        return QueueBuilder.durable(SHIPPING_QUEUE)
                .deadLetterExchange(ORDERS_DLX)
                .deadLetterRoutingKey(SHIPPING_DLQ)
                .build();
    }

    @Bean
    public Queue shippingDlq() {
        return QueueBuilder.durable(SHIPPING_DLQ).build();
    }

    @Bean
    public Binding shippingBinding(
            @Qualifier("shippingQueue") Queue shippingQueue,
            TopicExchange ordersExchange) {
        return BindingBuilder.bind(shippingQueue).to(ordersExchange).with(ROUTING_KEY_PATTERN);
    }

    @Bean
    public Binding shippingDlqBinding(
            @Qualifier("shippingDlq") Queue shippingDlq,
            @Qualifier("ordersDlx") DirectExchange ordersDlx) {
        return BindingBuilder.bind(shippingDlq).to(ordersDlx).with(SHIPPING_DLQ);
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
