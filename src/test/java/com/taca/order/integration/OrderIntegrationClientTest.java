package com.taca.order.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class OrderIntegrationClientTest {
    @Test void paymentAndInventoryLookupsUseSeparateServiceTokens() throws Exception {
        AtomicReference<String> paymentToken = new AtomicReference<>();
        AtomicReference<String> inventoryToken = new AtomicReference<>();
        HttpServer payment = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        HttpServer inventory = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        payment.createContext("/api/v1/payments", exchange -> {
            paymentToken.set(exchange.getRequestHeaders().getFirst("X-Internal-Service-Token"));
            byte[] body = "{\"data\":{\"status\":\"SUCCESS\"}}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) { output.write(body); }
        });
        inventory.createContext("/internal/inventory/reservations", exchange -> {
            inventoryToken.set(exchange.getRequestHeaders().getFirst("X-Internal-Service-Token"));
            byte[] body = "{\"data\":{\"status\":\"COMMITTED\"}}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) { output.write(body); }
        });
        payment.start();
        inventory.start();
        try {
            var client = new OrderIntegrationClient(new ObjectMapper(),
                    "http://127.0.0.1:" + payment.getAddress().getPort(),
                    "http://127.0.0.1:" + inventory.getAddress().getPort(),
                    "payment-secret", "inventory-secret");
            assertEquals("SUCCESS", client.paymentStatus(UUID.randomUUID()).path("status").asText());
            assertEquals("SUCCESS", client.refundStatus(UUID.randomUUID()).path("status").asText());
            assertEquals("COMMITTED", client.getReservation(UUID.randomUUID()).path("status").asText());
            assertEquals("payment-secret", paymentToken.get());
            assertEquals("inventory-secret", inventoryToken.get());
        } finally {
            payment.stop(0);
            inventory.stop(0);
        }
    }
}
