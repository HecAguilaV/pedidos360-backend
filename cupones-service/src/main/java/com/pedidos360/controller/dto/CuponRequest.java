package com.pedidos360.controller.dto;

import com.pedidos360.domain.TipoDescuento;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record CuponRequest(
        @NotBlank(message = "codigo es obligatorio")
        @Size(min = 3, max = 40, message = "codigo debe tener entre 3 y 40 caracteres")
        @Pattern(regexp = "^[a-zA-Z0-9_-]+$", message = "codigo solo permite letras, numeros, guion y guion bajo")
        String codigo,

        @NotBlank(message = "descripcion es obligatoria")
        @Size(max = 200)
        String descripcion,

        @NotNull(message = "tipoDescuento es obligatorio")
        TipoDescuento tipoDescuento,

        @NotNull(message = "valorDescuento es obligatorio")
        @DecimalMin(value = "1.0", message = "valorDescuento debe ser mayor o igual a 1")
        BigDecimal valorDescuento,

        @DecimalMin(value = "0.0", message = "montoMinimo no puede ser negativo")
        BigDecimal montoMinimo,

        @Min(value = 1, message = "usosMaximos debe ser al menos 1")
        Integer usosMaximos,

        Boolean activo,

        LocalDateTime fechaExpiracion
) {}
