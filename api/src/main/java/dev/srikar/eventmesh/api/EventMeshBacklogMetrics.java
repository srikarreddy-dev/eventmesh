package dev.srikar.eventmesh.api;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public final class EventMeshBacklogMetrics {
    private final DataSource source;
    private final AtomicLong events = new AtomicLong();
    private final AtomicLong webhooks = new AtomicLong();
    private final AtomicLong kafka = new AtomicLong();
    private final Counter refreshFailures;

    public EventMeshBacklogMetrics(DataSource source, MeterRegistry meters) {
        this.source = source;
        Gauge.builder("eventmesh.delivery.backlog", events, AtomicLong::get)
                .tag("destination", "event").register(meters);
        Gauge.builder("eventmesh.delivery.backlog", webhooks, AtomicLong::get)
                .tag("destination", "webhook").register(meters);
        Gauge.builder("eventmesh.delivery.backlog", kafka, AtomicLong::get)
                .tag("destination", "kafka").register(meters);
        refreshFailures = meters.counter("eventmesh.backlog.refresh.failures");
    }

    @PostConstruct
    void initialize() { refresh(); }

    @Scheduled(fixedDelayString="\${eventmesh.metrics.backlog-refresh-ms:15000}")
    public void refresh() {
        try (Connection c = source.getConnection()) {
            events.set(count(c, "SELECT count(*) FROM eventmesh_events WHERE status IN ('PENDING','RETRY_SCHEDULED')"));
            webhooks.set(count(c, "SELECT count(*) FROM eventmesh_webhook_deliveries WHERE status IN ('PENDING','RETRY_SCHEDULED')"));
            kafka.set(count(c, "SELECT count(*) FROM eventmesh_kafka_deliveries WHERE status IN ('PENDING','RETRY_SCHEDULED')"));
        } catch (SQLException failure) {
            refreshFailures.increment();
        }
    }

    private static long count(Connection c, String sql) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(sql)) {
            p.setQueryTimeout(3);
            try (ResultSet r = p.executeQuery()) { r.next(); return r.getLong(1); }
        }
    }
}
