package com.pedidos360.repository;

import com.pedidos360.domain.RedencionCupon;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface RedencionCuponRepository extends JpaRepository<RedencionCupon, Long> {
    boolean existsByOrderIdAndCodigoCuponIgnoreCase(Long orderId, String codigoCupon);
    List<RedencionCupon> findTop20ByOrderByFechaDesc();
}
