package com.pedidos360;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.controller.RabbitOpsController;
import com.pedidos360.service.RabbitAdminService;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Queue;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class RabbitOpsCrudTest {

    @Test
    void shouldCreateDeleteQueuesExchangesBindingsAndProtectCoreQueues() throws Exception {
        AmqpAdmin amqpAdmin = mock(AmqpAdmin.class);
        when(amqpAdmin.declareQueue(any(Queue.class))).thenReturn("cola-auditoria");
        when(amqpAdmin.deleteQueue("cola-auditoria")).thenReturn(true);
        when(amqpAdmin.deleteExchange("audit.exchange")).thenReturn(true);

        RabbitAdminService adminService = new RabbitAdminService(
                amqpAdmin, "localhost", 15672, "guest", "guest", new ObjectMapper()
        );
        MockMvc mockMvc = MockMvcBuilders.standaloneSetup(new RabbitOpsController(adminService)).build();

        // Create & delete dynamic queue
        mockMvc.perform(post("/api/v1/pagos/ops/rabbitmq/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"cola-auditoria\",\"durable\":true}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("cola-auditoria"));
        verify(amqpAdmin).declareQueue(any(Queue.class));

        // Create exchange & binding
        mockMvc.perform(post("/api/v1/pagos/ops/rabbitmq/exchanges")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"audit.exchange\",\"type\":\"topic\",\"durable\":true}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.type").value("topic"));
        verify(amqpAdmin).declareExchange(any(Exchange.class));

        mockMvc.perform(post("/api/v1/pagos/ops/rabbitmq/bindings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"queueName\":\"cola-auditoria\",\"exchangeName\":\"audit.exchange\",\"routingKey\":\"audit.#\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("BOUND"));
        verify(amqpAdmin).declareBinding(any(Binding.class));

        mockMvc.perform(delete("/api/v1/pagos/ops/rabbitmq/queues/cola-auditoria"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deleted").value(true));

        mockMvc.perform(delete("/api/v1/pagos/ops/rabbitmq/exchanges/audit.exchange"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deleted").value(true));

        // Guard: core operational queues, reserved amq.* names, and blank payloads are rejected with 400
        mockMvc.perform(delete("/api/v1/pagos/ops/rabbitmq/queues/stock-decrement"))
                .andExpect(status().isBadRequest());
        verify(amqpAdmin, never()).deleteQueue("stock-decrement");

        mockMvc.perform(post("/api/v1/pagos/ops/rabbitmq/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"amq.forbidden\"}"))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post("/api/v1/pagos/ops/rabbitmq/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"\"}"))
                .andExpect(status().isBadRequest());
    }
}
