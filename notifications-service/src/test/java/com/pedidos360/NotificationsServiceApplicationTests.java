package com.pedidos360;

import com.pedidos360.event.OrdenCreadaEvent;
import com.pedidos360.event.PagoProcesadoEvent;
import com.pedidos360.listener.OrderNotificationListener;
import com.pedidos360.listener.PaymentNotificationListener;
import com.pedidos360.service.EmailService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.mail.username=",
        "spring.rabbitmq.listener.simple.auto-startup=false"
})
@AutoConfigureMockMvc
@ActiveProfiles("dev")
class NotificationsServiceApplicationTests {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void contextLoads() {
    }

    @Test
    void shouldSendCustomEmailViaFormEndpointAndStripSurroundingQuotes() throws Exception {
        mockMvc.perform(post("/api/email/enviar")
                        .contentType(MediaType.MULTIPART_FORM_DATA)
                        .param("to", "\"correo-del-profesor@duocuc.cl\"")
                        .param("subject", "\"Prueba en Vivo Evaluacion 2 - Pedidos360\"")
                        .param("body", "\"Demostración exitosa: Notificación enviada.\""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.exito").value(true))
                .andExpect(jsonPath("$.destinatario").value("correo-del-profesor@duocuc.cl"))
                .andExpect(jsonPath("$.asunto").value("Prueba en Vivo Evaluacion 2 - Pedidos360"))
                .andExpect(jsonPath("$.mensaje").value("¡Correo enviado exitosamente a correo-del-profesor@duocuc.cl!"));
    }

    @Test
    void shouldReturnBadRequestWhenRecipientIsBlank() throws Exception {
        mockMvc.perform(post("/api/email/enviar")
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .param("to", "   ")
                        .param("subject", "Test"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.exito").value(false));
    }

    @Test
    void shouldKeepDirectJsonNotificationEndpointWorking() throws Exception {
        mockMvc.perform(post("/api/v1/notificaciones/enviar")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"destinatario\":\"cliente@pedidos360.cl\",\"asunto\":\"Boleta Test\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.exito").value(true))
                .andExpect(jsonPath("$.destinatario").value("cliente@pedidos360.cl"));
    }

    @Test
    void shouldSafelyHandleHtmlSpecialCharactersInCustomEmailEndpoint() throws Exception {
        mockMvc.perform(post("/api/email/enviar")
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .param("to", "profesor@duocuc.cl")
                        .param("subject", "Alerta <Stock & Pagos>")
                        .param("body", "Monto > $1000 & <script>alert(1)</script>"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.exito").value(true))
                .andExpect(jsonPath("$.asunto").value("Alerta <Stock & Pagos>"));
    }

    @Test
    void shouldSendPendingEmailForPendienteWebpayAndPaidReceiptOnlyAfterPagoProcesadoApproved() {
        EmailService emailSpy = spy(new EmailService(mock(JavaMailSender.class)));
        OrderNotificationListener orderListener = new OrderNotificationListener(emailSpy);
        PaymentNotificationListener paymentListener = new PaymentNotificationListener(emailSpy, orderListener);

        OrdenCreadaEvent pendingOrder = new OrdenCreadaEvent(
                901L,
                "Hector Aguila",
                "he.aguila@duocuc.cl",
                new BigDecimal("19990"),
                "PENDIENTE_WEBPAY",
                List.of(new OrdenCreadaEvent.ItemOrdenEvent("PROD-002", "Mouse Pro", 1, new BigDecimal("19990"))),
                LocalDateTime.now()
        );

        orderListener.onOrderCreated(pendingOrder);
        verify(emailSpy).sendOrderPendingPaymentEmail(pendingOrder);
        verify(emailSpy, never()).sendOrderReceiptEmail(pendingOrder);
        assertThat(orderListener.getOrderContext(901L)).isNotNull();

        PagoProcesadoEvent approvedPayment = new PagoProcesadoEvent(
                55L,
                901L,
                "tok-wp-901",
                "Hector Aguila",
                new BigDecimal("19990"),
                "APROBADO",
                "AUTH-901",
                LocalDateTime.now()
        );

        paymentListener.onPaymentProcessed(approvedPayment);
        verify(emailSpy).sendPaymentConfirmedReceiptEmail(
                901L,
                "Hector Aguila",
                "he.aguila@duocuc.cl",
                new BigDecimal("19990"),
                pendingOrder.items(),
                "AUTH-901"
        );
        assertThat(orderListener.getOrderContext(901L)).isNull();
    }
}

