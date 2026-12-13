package com.taca.order.observability;

import java.sql.Connection;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

@Service
public class HealthProbeService {

    private static final int TIMEOUT_MILLIS = 2000;
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);
    private static final java.util.concurrent.Executor EXECUTOR = task -> Thread.ofVirtual().start(task);

    private final DataSource dataSource;
    private final KafkaAdmin kafkaAdmin;

    public HealthProbeService(DataSource dataSource, KafkaAdmin kafkaAdmin) {
        this.dataSource = dataSource;
        this.kafkaAdmin = kafkaAdmin;
    }

    public Readiness check() {
        CompletableFuture<Boolean> mysql = CompletableFuture.supplyAsync(this::mysqlReady, EXECUTOR);
        CompletableFuture<Boolean> kafka = CompletableFuture.supplyAsync(this::kafkaReady, EXECUTOR);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS + 500L);
        boolean mysqlUp = await(mysql, deadline);
        boolean kafkaUp = await(kafka, deadline);
        Map<String, String> checks = new LinkedHashMap<>();
        checks.put("mysql", mysqlUp ? "UP" : "DOWN");
        checks.put("kafka", kafkaUp ? "UP" : "DOWN");
        return new Readiness(mysqlUp && kafkaUp, Map.copyOf(checks));
    }

    private boolean mysqlReady() {
        try (Connection connection = dataSource.getConnection()) {
            return connection.isValid(2);
        } catch (Exception ignored) {
            return false;
        }
    }

    private boolean kafkaReady() {
        try (AdminClient client = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            String clusterId = client.describeCluster(new DescribeClusterOptions().timeoutMs(TIMEOUT_MILLIS))
                    .clusterId().get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            return clusterId != null && !clusterId.isBlank();
        } catch (Exception ignored) {
            return false;
        }
    }

    private boolean await(CompletableFuture<Boolean> future, long deadline) {
        try {
            return Boolean.TRUE.equals(future.get(
                    Math.max(1L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS));
        } catch (Exception ignored) {
            future.cancel(true);
            return false;
        }
    }

    public record Readiness(boolean ready, Map<String, String> checks) { }
}
