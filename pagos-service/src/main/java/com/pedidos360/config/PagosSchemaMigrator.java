package com.pedidos360.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Ensures existing PostgreSQL databases created in Unidad 1/2 (where pagos.transaccion_id
 * was VARCHAR(60)) are idempotently widened to VARCHAR(120) so 64-char Transbank token_ws
 * values never fail with "value too long for type character varying(60)".
 */
@Component
public class PagosSchemaMigrator implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(PagosSchemaMigrator.class);

    private final JdbcTemplate jdbcTemplate;

    public PagosSchemaMigrator(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void run(ApplicationArguments args) {
        try {
            jdbcTemplate.execute("ALTER TABLE IF EXISTS pagos ALTER COLUMN transaccion_id TYPE VARCHAR(120)");
            log.info("[MIGRACION] Verificada columna pagos.transaccion_id VARCHAR(120)");
        } catch (Exception ex) {
            log.warn("[MIGRACION] No se pudo verificar/ensanchar pagos.transaccion_id: {}", ex.getMessage());
        }
    }
}
