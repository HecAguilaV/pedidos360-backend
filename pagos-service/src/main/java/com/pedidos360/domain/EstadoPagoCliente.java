package com.pedidos360.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDateTime;

@Entity
@Table(name = "estado_pago_cliente")
public class EstadoPagoCliente {

    @Id
    @Column(name = "id_clave", length = 120)
    private String idClave;

    @Column(name = "id_cliente", length = 120)
    private String idCliente;

    @Column(name = "tarjeta_enmascarada", length = 40)
    private String tarjetaEnmascarada;

    @Column(name = "cantidad_intentos", nullable = false)
    private int cantidadIntentos;

    @Column(nullable = false)
    private boolean bloqueado;

    @Column(name = "bloqueado_hasta")
    private LocalDateTime bloqueadoHasta;

    @Column(name = "actualizado_en", nullable = false)
    private LocalDateTime actualizadoEn;

    public EstadoPagoCliente() {
    }

    public EstadoPagoCliente(String idClave, String idCliente, String tarjetaEnmascarada, LocalDateTime actualizadoEn) {
        this.idClave = idClave;
        this.idCliente = idCliente;
        this.tarjetaEnmascarada = tarjetaEnmascarada;
        this.cantidadIntentos = 0;
        this.bloqueado = false;
        this.actualizadoEn = actualizadoEn;
    }

    public String getIdClave() {
        return idClave;
    }

    public void setIdClave(String idClave) {
        this.idClave = idClave;
    }

    public String getIdCliente() {
        return idCliente;
    }

    public void setIdCliente(String idCliente) {
        this.idCliente = idCliente;
    }

    public String getTarjetaEnmascarada() {
        return tarjetaEnmascarada;
    }

    public void setTarjetaEnmascarada(String tarjetaEnmascarada) {
        this.tarjetaEnmascarada = tarjetaEnmascarada;
    }

    public int getCantidadIntentos() {
        return cantidadIntentos;
    }

    public void setCantidadIntentos(int cantidadIntentos) {
        this.cantidadIntentos = cantidadIntentos;
    }

    public boolean isBloqueado() {
        return bloqueado;
    }

    public void setBloqueado(boolean bloqueado) {
        this.bloqueado = bloqueado;
    }

    public LocalDateTime getBloqueadoHasta() {
        return bloqueadoHasta;
    }

    public void setBloqueadoHasta(LocalDateTime bloqueadoHasta) {
        this.bloqueadoHasta = bloqueadoHasta;
    }

    public LocalDateTime getActualizadoEn() {
        return actualizadoEn;
    }

    public void setActualizadoEn(LocalDateTime actualizadoEn) {
        this.actualizadoEn = actualizadoEn;
    }
}
