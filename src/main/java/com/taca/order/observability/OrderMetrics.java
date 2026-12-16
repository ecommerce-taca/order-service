package com.taca.order.observability;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class OrderMetrics {
    public OrderMetrics(JdbcTemplate jdbc, MeterRegistry registry) {
        Gauge.builder("order.outbox.pending", jdbc, db -> count(db,
                "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL AND dlq_at IS NULL"))
                .description("Unpublished outbox events").register(registry);
        Gauge.builder("order.outbox.dlq", jdbc, db -> count(db,
                "SELECT COUNT(*) FROM outbox_events WHERE dlq_at IS NOT NULL AND published_at IS NULL"))
                .description("Outbox events requiring operator replay").register(registry);
    }

    private static double count(JdbcTemplate jdbc, String sql) {
        try { Long value = jdbc.queryForObject(sql, Long.class); return value == null ? 0 : value; }
        catch (RuntimeException ex) { return Double.NaN; }
    }
}
