package com.pedidos360.controller.dto;

import java.math.BigDecimal;

public record ValidarCuponResponse(
        boolean valido,
        boolean bloqueadoFraude,
        String codigo,
        String tipoDescuento,
        BigDecimal descuentoAplicado,
        BigDecimal montoOriginal,
        BigDecimal montoFinal,
        String mensaje,
        String apiVersion
) {}
