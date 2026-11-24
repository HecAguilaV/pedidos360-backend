package com.pedidos360.controller;

import com.pedidos360.domain.Pago;
import com.pedidos360.event.PagoProcesadoEvent;
import com.pedidos360.repository.PagoRepository;
import com.pedidos360.service.AntifraudVelocityService;
import com.pedidos360.service.AntifraudVelocityService.AntifraudDecision;
import com.pedidos360.service.WebpayGatewayClient;
import com.pedidos360.service.WebpayGatewayClient.WebpayCommitResult;
import com.pedidos360.service.WebpayGatewayClient.WebpayCreateResult;
import com.pedidos360.service.WebpayPaymentService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class WebpayControllerTest {

    @Mock
    private WebpayGatewayClient webpayGatewayClient;

    @Mock
    private AntifraudVelocityService antifraudService;

    @Mock
    private PagoRepository pagoRepository;

    @Mock
    private RabbitTemplate rabbitTemplate;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        WebpayPaymentService paymentService = new WebpayPaymentService(
                webpayGatewayClient, antifraudService, pagoRepository, rabbitTemplate
        );
        WebpayController controller = new WebpayController(paymentService, antifraudService);
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    void shouldInitiateWebpayTransactionWhenAllowedAndReturn429WhenBlockedByAntifraud() throws Exception {
        when(antifraudService.checkAndRecordAttempt(eq("cli@duoc.cl"), eq("4051885600446623"), eq(50L), eq(new BigDecimal("149990")), eq("WEBPAY_PLUS")))
                .thenReturn(AntifraudDecision.allowed("CARD-abc", "4051 **** **** 6623", 1));
        when(webpayGatewayClient.createTransaction(anyString(), anyString(), anyDouble(), anyString()))
                .thenReturn(new WebpayCreateResult("https://webpay3gint.transbank.cl/webpayserver/initTransaction", "01ab2c3d4e5f67890123456789abcdef0123456789abcdef0123456789abcdef"));
        when(pagoRepository.findByOrderId(50L)).thenReturn(Optional.empty());
        when(pagoRepository.save(any(Pago.class))).thenAnswer(inv -> inv.getArgument(0));

        mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":50,\"clientId\":\"cli@duoc.cl\",\"amount\":149990,\"cardNumber\":\"4051885600446623\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("INITIATED"))
                .andExpect(jsonPath("$.url").value("https://webpay3gint.transbank.cl/webpayserver/initTransaction"))
                .andExpect(jsonPath("$.cardMasked").value("4051 **** **** 6623"));

        // Blocked case -> HTTP 429
        when(antifraudService.checkAndRecordAttempt(eq("cli@duoc.cl"), eq("4051885600446623"), eq(51L), eq(new BigDecimal("149990")), eq("WEBPAY_PLUS")))
                .thenReturn(AntifraudDecision.blocked("CARD-abc", "4051 **** **** 6623", 4, LocalDateTime.now().plusMinutes(30), "Bloqueado por velocidad"));

        mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":51,\"clientId\":\"cli@duoc.cl\",\"amount\":149990,\"cardNumber\":\"4051885600446623\"}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.blocked").value(true))
                .andExpect(jsonPath("$.attemptCount").value(4));
    }

    @Test
    void shouldCommitAuthorizedWebpayPaymentAndPublishP2PEventToRabbitMQ() throws Exception {
        String tokenWs = "01ab2c3d4e5f67890123456789abcdef0123456789abcdef0123456789abcdef";
        Pago pending = new Pago(50L, tokenWs, "cli@duoc.cl", new BigDecimal("149990"), "WEBPAY_PLUS", "PENDIENTE_WEBPAY", "P360-50-ABC", LocalDateTime.now());
        pending.setId(7L);

        when(webpayGatewayClient.commitTransaction(tokenWs))
                .thenReturn(new WebpayCommitResult("AUTHORIZED", 0, "P360-50-ABC", "cli@duoc.cl", 149990.0, "1213", "6623", "VN"));
        when(pagoRepository.findByTransaccionId(tokenWs)).thenReturn(Optional.of(pending));
        when(pagoRepository.save(any(Pago.class))).thenAnswer(inv -> inv.getArgument(0));

        mockMvc.perform(post("/api/v1/pagos/webpay/commit").param("token_ws", tokenWs))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.approved").value(true))
                .andExpect(jsonPath("$.pagoEstado").value("APROBADO"))
                .andExpect(jsonPath("$.authorizationCode").value("1213"));

        ArgumentCaptor<PagoProcesadoEvent> eventCaptor = ArgumentCaptor.forClass(PagoProcesadoEvent.class);
        verify(rabbitTemplate).convertAndSend(eq("payments.direct.exchange"), eq("pago.procesado"), eventCaptor.capture());
        assertThat(eventCaptor.getValue().orderId()).isEqualTo(50L);
        assertThat(eventCaptor.getValue().estado()).isEqualTo("APROBADO");
        verify(antifraudService).resetOnSuccessfulPayment("cli@duoc.cl", null);
    }

    @Test
    void shouldReturn400WhenWebpayCommitIsRejected() throws Exception {
        String tokenWs = "rejected-token-123";
        when(webpayGatewayClient.commitTransaction(tokenWs))
                .thenReturn(new WebpayCommitResult("FAILED", -1, "P360-52-XYZ", "cli@duoc.cl", 149990.0, "", "0568", "VN"));
        when(pagoRepository.findByTransaccionId(tokenWs)).thenReturn(Optional.empty());
        when(pagoRepository.save(any(Pago.class))).thenAnswer(inv -> inv.getArgument(0));

        mockMvc.perform(post("/api/v1/pagos/webpay/commit")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"token_ws\":\"rejected-token-123\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.approved").value(false))
                .andExpect(jsonPath("$.pagoEstado").value("RECHAZADO"));

        verify(antifraudService, never()).resetOnSuccessfulPayment(any(), any());
    }
}
