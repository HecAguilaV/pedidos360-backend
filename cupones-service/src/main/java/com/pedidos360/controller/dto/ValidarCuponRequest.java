package com.pedidos360.controller.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public record ValidarCuponRequest(
        @NotBlank(message = "codigo es obligatorio")
        String codigo,

        @NotNull(message = "montoCompra es obligatorio")
        @DecimalMin(value = "0.0", message = "montoCompra no puede ser negativo")
        BigDecimal montoCompra,

        String clientId
) {}
