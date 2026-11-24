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
    public static final String CART_CLEAR_QUEUE = "cart-clear";
    public static final String CART_CLEAR_DLQ = "cart-clear.dlq";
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
    public Queue cartClearQueue() {
        return QueueBuilder.durable(CART_CLEAR_QUEUE)
                .deadLetterExchange(ORDERS_DLX)
                .deadLetterRoutingKey(CART_CLEAR_DLQ)
                .build();
    }

    @Bean
    public Queue cartClearDlq() {
        return QueueBuilder.durable(CART_CLEAR_DLQ).build();
    }

    @Bean
    public Binding cartClearBinding(
            @Qualifier("cartClearQueue") Queue cartClearQueue,
            TopicExchange ordersExchange) {
        return BindingBuilder.bind(cartClearQueue).to(ordersExchange).with(ROUTING_KEY_PATTERN);
    }

    @Bean
    public Binding cartClearDlqBinding(
            @Qualifier("cartClearDlq") Queue cartClearDlq,
            @Qualifier("ordersDlx") DirectExchange ordersDlx) {
        return BindingBuilder.bind(cartClearDlq).to(ordersDlx).with(CART_CLEAR_DLQ);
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
