package com.pedidos360.config;

import com.pedidos360.domain.Cupon;
import com.pedidos360.domain.TipoDescuento;
import com.pedidos360.repository.CuponRepository;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Component
public class DataInitializer implements CommandLineRunner {

    private final CuponRepository cuponRepository;

    public DataInitializer(CuponRepository cuponRepository) {
        this.cuponRepository = cuponRepository;
    }

    @Override
    public void run(String... args) {
        seed("DUOC10", "10% de descuento comunidad Cloud Native", TipoDescuento.PORCENTAJE,
                new BigDecimal("10"), BigDecimal.ZERO, 500, true, LocalDateTime.now().plusYears(1));
        seed("BIENVENIDO15", "15% OFF primera compra desde $20.000 CLP", TipoDescuento.PORCENTAJE,
                new BigDecimal("15"), new BigDecimal("20000"), 200, true, LocalDateTime.now().plusMonths(6));
        seed("TECHO5000", "$5.000 CLP de descuento sobre $25.000 CLP", TipoDescuento.MONTO_FIJO,
                new BigDecimal("5000"), new BigDecimal("25000"), 100, true, LocalDateTime.now().plusMonths(6));
        seed("EXPIRADO20", "Cupón vencido para pruebas de validación negativa", TipoDescuento.PORCENTAJE,
                new BigDecimal("20"), BigDecimal.ZERO, 50, true, LocalDateTime.now().minusDays(2));
    }

    private void seed(
            String codigo,
            String descripcion,
            TipoDescuento tipo,
            BigDecimal valor,
            BigDecimal montoMinimo,
            int usosMaximos,
            boolean activo,
            LocalDateTime fechaExpiracion) {
        if (cuponRepository.findByCodigoIgnoreCase(codigo).isPresent()) {
            return;
        }
        Cupon cupon = new Cupon();
        cupon.setCodigo(codigo);
        cupon.setDescripcion(descripcion);
        cupon.setTipoDescuento(tipo);
        cupon.setValorDescuento(valor);
        cupon.setMontoMinimo(montoMinimo);
        cupon.setUsosMaximos(usosMaximos);
        cupon.setUsosActuales(0);
        cupon.setActivo(activo);
        cupon.setFechaExpiracion(fechaExpiracion);
        cuponRepository.save(cupon);
    }
}
