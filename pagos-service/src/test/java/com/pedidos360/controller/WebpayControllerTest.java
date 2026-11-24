package com.pedidos360.controller;

import com.pedidos360.domain.Pago;
import com.pedidos360.repository.PagoRepository;
import com.pedidos360.service.AntifraudVelocityService;
import com.pedidos360.service.AntifraudVelocityService.AntifraudDecision;
import com.pedidos360.service.WebpayGatewayClient;
import com.pedidos360.service.WebpayGatewayClient.WebpayCommitResult;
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
import java.util.Optional;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Focused fault-injection tests for gateway failure boundaries (Transbank HTTP timeouts with null
 * messages, missing token_ws, and rejected 0-amount fallback). End-to-end antifraud + SQL + Kafka
 * + Webpay flows run unmocked in PagosEndToEndIntegrationTest.
 */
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
    void shouldReturn502SafeJsonWhenTransbankGatewayThrowsNullMessageTimeout() throws Exception {
        when(antifraudService.checkAndRecordAttempt(any(), any(), any(), any(), any()))
                .thenReturn(AntifraudDecision.allowed("CLIENT-u", "TARJETA-WEBPAY", 1));
        when(pagoRepository.findByOrderId(50L)).thenReturn(Optional.empty());
        when(webpayGatewayClient.createTransaction(anyString(), anyString(), anyDouble(), anyString()))
                .thenThrow(new TimeoutException()); // null message must not NPE Map.of

        mockMvc.perform(post("/api/v1/pagos/webpay/iniciar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"orderId\":50,\"clientId\":\"cli@duoc.cl\",\"amount\":149990}"))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.error").value("WEBPAY_INIT_ERROR"))
                .andExpect(jsonPath("$.details").value("TimeoutException"));

        when(pagoRepository.findByTransaccionId("tok-timeout")).thenReturn(Optional.empty());
        when(webpayGatewayClient.commitTransaction("tok-timeout"))
                .thenThrow(new TimeoutException());

        mockMvc.perform(post("/api/v1/pagos/webpay/commit").param("token_ws", "tok-timeout"))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.error").value("WEBPAY_COMMIT_ERROR"))
                .andExpect(jsonPath("$.details").value("TimeoutException"));
    }

    @Test
    void shouldRejectMissingTokenWsAndHandleZeroAmountRejectedCommit() throws Exception {
        mockMvc.perform(post("/api/v1/pagos/webpay/commit")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("MISSING_TOKEN_WS"));

        String tokenWs = "rejected-token-123";
        when(pagoRepository.findByTransaccionId(tokenWs)).thenReturn(Optional.empty());
        when(pagoRepository.findByOrderId(52L)).thenReturn(Optional.empty());
        when(webpayGatewayClient.commitTransaction(tokenWs))
                .thenReturn(new WebpayCommitResult("FAILED", -1, "P360-52-XYZ", "cli@duoc.cl", 0.0, "", "0568", "VN"));
        when(pagoRepository.save(any(Pago.class))).thenAnswer(inv -> inv.getArgument(0));

        mockMvc.perform(post("/api/v1/pagos/webpay/commit")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"token_ws\":\"rejected-token-123\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.approved").value(false))
                .andExpect(jsonPath("$.pagoEstado").value("RECHAZADO"));

        ArgumentCaptor<Pago> savedCaptor = ArgumentCaptor.forClass(Pago.class);
        verify(pagoRepository).save(savedCaptor.capture());
        assertThat(savedCaptor.getValue().getMonto()).isEqualByComparingTo(BigDecimal.ONE);
        verify(antifraudService, never()).resetByEntityKey(anyString());
    }
}
