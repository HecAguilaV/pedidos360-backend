package com.pedidos360.repository;

import com.pedidos360.domain.EstadoPagoCliente;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface EstadoPagoClienteRepository extends JpaRepository<EstadoPagoCliente, String> {
}
