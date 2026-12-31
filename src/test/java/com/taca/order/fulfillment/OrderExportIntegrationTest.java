package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.containers.wait.strategy.Wait;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
class OrderExportIntegrationTest {
    private static final String DEFAULT_MINIO_IMAGE = "public.ecr.aws/y9w4h2u9/minio:RELEASE.2025-09-07T16-13-09Z";

    private static String minioImage() {
        String configured = System.getenv("MINIO_IMAGE");
        return configured == null || configured.isBlank() ? DEFAULT_MINIO_IMAGE : configured.trim();
    }

    @Container
    static final GenericContainer<?> MINIO = new GenericContainer<>(minioImage())
            .withExposedPorts(9000).withEnv("MINIO_ROOT_USER", "order_minio")
            .withEnv("MINIO_ROOT_PASSWORD", "order_minio_local_dev")
            .withCommand("server", "/data")
            .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));

    @Test
    @SuppressWarnings("unchecked")
    void signedCsvAndXlsxUrlsDownloadRealObjects() throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.queryForObject(anyString(), org.mockito.ArgumentMatchers.eq(Long.class),
                org.mockito.ArgumentMatchers.<Object[]>any())).thenReturn(0L);
        when(jdbc.query(anyString(), any(RowMapper.class), org.mockito.ArgumentMatchers.<Object[]>any()))
                .thenReturn(List.of());
        var export = new OrderExportService(jdbc, new ObjectMapper(),
                "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000),
                "order_minio", "order_minio_local_dev", "order-exports-test", 60, 10000);
        for (String format : List.of("csv", "xlsx")) {
            var result = export.export(List.of(UUID.randomUUID()), null, null, null, format);
            assertEquals(0, result.get("row_count"));
            String url = result.get("export_url").toString();
            assertTrue(url.contains("X-Amz-Signature="));
            var response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, response.statusCode());
            assertTrue(response.body().length > 100);
            if (format.equals("csv")) assertTrue(new String(response.body(), java.nio.charset.StandardCharsets.UTF_8)
                    .contains("order_number,status"));
            else assertEquals('P', response.body()[0]);
        }
    }
}
