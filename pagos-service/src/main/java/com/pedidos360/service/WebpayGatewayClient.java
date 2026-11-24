package com.pedidos360.service;

public interface WebpayGatewayClient {

    WebpayCreateResult createTransaction(String buyOrder, String sessionId, double amount, String returnUrl) throws Exception;

    WebpayCommitResult commitTransaction(String tokenWs) throws Exception;

    record WebpayCreateResult(String url, String token) {
    }

    record WebpayCommitResult(
            String status,
            int responseCode,
            String buyOrder,
            String sessionId,
            double amount,
            String authorizationCode,
            String cardNumber,
            String paymentTypeCode
    ) {
    }
}
