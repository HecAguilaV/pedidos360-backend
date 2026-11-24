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
    public static final String STOCK_QUEUE = "stock-decrement";
    public static final String STOCK_DLQ = "stock-decrement.dlq";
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
    public Queue stockQueue() {
        return QueueBuilder.durable(STOCK_QUEUE)
                .deadLetterExchange(ORDERS_DLX)
                .deadLetterRoutingKey(STOCK_DLQ)
                .build();
    }

    @Bean
    public Queue stockDlq() {
        return QueueBuilder.durable(STOCK_DLQ).build();
    }

    @Bean
    public Binding stockBinding(
            @Qualifier("stockQueue") Queue stockQueue,
            TopicExchange ordersExchange) {
        return BindingBuilder.bind(stockQueue).to(ordersExchange).with(ROUTING_KEY_PATTERN);
    }

    @Bean
    public Binding stockDlqBinding(
            @Qualifier("stockDlq") Queue stockDlq,
            @Qualifier("ordersDlx") DirectExchange ordersDlx) {
        return BindingBuilder.bind(stockDlq).to(ordersDlx).with(STOCK_DLQ);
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
