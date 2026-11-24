package com.pedidos360.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDateTime;

@Entity
@Table(name = "alertas_fraude")
public class AlertaFraude {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "id_clave", nullable = false, length = 120)
    private String idClave;

    @Column(name = "id_cliente", nullable = false, length = 120)
    private String idCliente;

    @Column(name = "tarjeta_enmascarada", length = 40)
    private String tarjetaEnmascarada;

    @Column(name = "cantidad_intentos", nullable = false)
    private int cantidadIntentos;

    @Column(name = "ventana_segundos", nullable = false)
    private long ventanaSegundos;

    @Column(nullable = false, length = 255)
    private String motivo;

    @Column(name = "creado_en", nullable = false)
    private LocalDateTime creadoEn;

    public AlertaFraude() {
    }

    public AlertaFraude(
            String idClave,
            String idCliente,
            String tarjetaEnmascarada,
            int cantidadIntentos,
            long ventanaSegundos,
            String motivo,
            LocalDateTime creadoEn) {
        this.idClave = idClave;
        this.idCliente = idCliente;
        this.tarjetaEnmascarada = tarjetaEnmascarada;
        this.cantidadIntentos = cantidadIntentos;
        this.ventanaSegundos = ventanaSegundos;
        this.motivo = motivo;
        this.creadoEn = creadoEn;
    }

    public Long getId() {
        return id;
    }

    public String getIdClave() {
        return idClave;
    }

    public String getIdCliente() {
        return idCliente;
    }

    public String getTarjetaEnmascarada() {
        return tarjetaEnmascarada;
    }

    public int getCantidadIntentos() {
        return cantidadIntentos;
    }

    public long getVentanaSegundos() {
        return ventanaSegundos;
    }

    public String getMotivo() {
        return motivo;
    }

    public LocalDateTime getCreadoEn() {
        return creadoEn;
    }
}
