package com.pedidos360.repository;

import com.pedidos360.model.Pedido;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.Collection;
import java.util.List;

@Repository
public interface PedidoRepository extends JpaRepository<Pedido, Long> {
    List<Pedido> findByClienteContainingIgnoreCase(String cliente);
    List<Pedido> findByEstado(String estado);

    @Query("SELECT p FROM Pedido p WHERE LOWER(p.clienteEmail) IN :emails ORDER BY p.id DESC")
    List<Pedido> findByClienteEmailInIgnoreCase(@Param("emails") Collection<String> emails);
}
