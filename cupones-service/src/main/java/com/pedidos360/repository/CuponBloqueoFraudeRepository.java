package com.pedidos360.repository;

import com.pedidos360.domain.CuponBloqueoFraude;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface CuponBloqueoFraudeRepository extends JpaRepository<CuponBloqueoFraude, Long> {
    Optional<CuponBloqueoFraude> findByEntityKeyIgnoreCase(String entityKey);
    List<CuponBloqueoFraude> findByBloqueadoHastaAfterOrderByBloqueadoHastaDesc(LocalDateTime now);
}
