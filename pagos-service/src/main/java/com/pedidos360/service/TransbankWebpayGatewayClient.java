package com.pedidos360.service;

import cl.transbank.common.IntegrationApiKeys;
import cl.transbank.webpay.webpayplus.WebpayPlus;
import cl.transbank.webpay.webpayplus.responses.WebpayPlusTransactionCommitResponse;
import cl.transbank.webpay.webpayplus.responses.WebpayPlusTransactionCreateResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TransbankWebpayGatewayClient implements WebpayGatewayClient {

    @Value("${webpay.commerce-code:597055555532}")
    private String commerceCode;

    @Override
    public WebpayCreateResult createTransaction(String buyOrder, String sessionId, double amount, String returnUrl) throws Exception {
        WebpayPlus.Transaction tx = WebpayPlus.Transaction.buildForIntegration(commerceCode, IntegrationApiKeys.WEBPAY);
        WebpayPlusTransactionCreateResponse response = tx.create(buyOrder, sessionId, amount, returnUrl);
        return new WebpayCreateResult(response.getUrl(), response.getToken());
    }

    @Override
    public WebpayCommitResult commitTransaction(String tokenWs) throws Exception {
        WebpayPlus.Transaction tx = WebpayPlus.Transaction.buildForIntegration(commerceCode, IntegrationApiKeys.WEBPAY);
        WebpayPlusTransactionCommitResponse response = tx.commit(tokenWs);
        String cardLast4 = response.getCardDetail() != null ? response.getCardDetail().getCardNumber() : "";
        return new WebpayCommitResult(
                response.getStatus(),
                response.getResponseCode(),
                response.getBuyOrder(),
                response.getSessionId(),
                response.getAmount(),
                response.getAuthorizationCode(),
                cardLast4,
                response.getPaymentTypeCode()
        );
    }
}
