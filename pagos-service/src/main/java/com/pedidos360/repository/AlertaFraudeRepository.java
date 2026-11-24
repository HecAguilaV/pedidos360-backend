package com.pedidos360.repository;

import com.pedidos360.domain.AlertaFraude;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface AlertaFraudeRepository extends JpaRepository<AlertaFraude, Long> {
    List<AlertaFraude> findTop50ByOrderByCreadoEnDesc();
}
