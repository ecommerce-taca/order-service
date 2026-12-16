package com.taca.order.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.PaymentStatus;
import com.taca.order.domain.UuidV7;
import com.taca.order.internal.InternalOrderController;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = {"spring.config.import=", "order.security.internal-token=test-token",
        "order.phase3.enabled=false", "order.phase3.consumer-enabled=true"})
class OrderKafkaIntegrationTest {
    @Container static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");
    @Container static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

    @DynamicPropertySource
    static void dependencies(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> "order-phase3-kafka-test");
    }

    @Autowired InternalOrderController controller;
    @Autowired OrderRepository orders;
    @Autowired JdbcTemplate jdbc;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ObjectMapper json;

    @Test void invoiceIssuedUsesNotificationTopic() throws Exception {
        UUID invoiceId = UuidV7.generate(), eventId = UuidV7.generate();
        String payload = json.writeValueAsString(Map.of("invoice_id", invoiceId.toString(),
                "order_code", "TC-TEST", "invoice_url", "https://example.test/api/v1/orders/1/invoice/pdf",
                "buyer", Map.of("user_id", UuidV7.generate().toString(), "email", "buyer@example.test")));
        jdbc.update("INSERT INTO outbox_events (event_id,aggregate_type,aggregate_id,event_type,schema_version,payload,occurred_at,attempt_count) "
                        + "VALUES (?,?,?,?,?,?,NOW(6),0)", UuidBinary.encode(eventId), "INVOICE",
                UuidBinary.encode(invoiceId), "invoice.issued", 1, payload);
        new OrderOutboxPublisher(jdbc, kafka, json, "order.events.v1", "invoice.events.v1").publish();
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "invoice-verifier-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        boolean found = false;
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of("invoice.events.v1"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!found && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    var envelope = json.readTree(record.value());
                    if (eventId.toString().equals(envelope.path("event_id").asText())) {
                        assertEquals("invoice.issued", envelope.path("event_type").asText());
                        assertEquals("TC-TEST", envelope.path("payload").path("order_code").asText());
                        found = true;
                    }
                }
            }
        }
        assertTrue(found);
    }

    @Test void brokerDeliversPaymentAndInventoryEventsToTransactionalConsumers() throws Exception {
        UUID buyer = UuidV7.generate();
        UUID codGroup = UuidV7.generate(), codOrder = UuidV7.generate();
        controller.create("test-token", codGroup.toString(), request(codGroup, codOrder, buyer, "COD"));
        UUID reservation = jdbc.query("SELECT reservation_id FROM inventory_commit_intents WHERE order_id=?",
                (rs, n) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(codOrder)).getFirst();
        send("inventory.events.v1", reservation, "inventory.reservation.committed", json.writeValueAsString(Map.of(
                "reservation_id", reservation.toString(), "order_id", codOrder.toString(), "status", "COMMITTED")));
        await(() -> orders.findById(codOrder).orElseThrow().status() == OrderStatus.CONFIRMED);

        UUID group = UuidV7.generate(), order = UuidV7.generate(), payment = UUID.randomUUID();
        controller.create("test-token", group.toString(), request(group, order, buyer, "VNPAY"));
        jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                UuidBinary.encode(payment), UuidBinary.encode(group));
        jdbc.update("UPDATE orders SET payment_id=? WHERE id=?", UuidBinary.encode(payment), UuidBinary.encode(order));
        send("payment.events.v1", payment, "payment.succeeded", json.writeValueAsString(Map.of(
                "paymentId", Map.of("value", payment.toString()),
                "capturedAmount", Map.of("amount", 910, "currency", "VND"),
                "occurredAt", Instant.now().toString())));
        await(() -> orders.findById(order).orElseThrow().paymentStatus() == PaymentStatus.SUCCESS);
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM inventory_commit_intents WHERE order_id=?",
                Integer.class, UuidBinary.encode(order)));

        new OrderOutboxPublisher(jdbc, kafka, json, "order.events.v1").publish();
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "order-outbox-verifier-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        boolean found = false;
        try (var consumer = new KafkaConsumer<String, String>(properties)) {
            consumer.subscribe(List.of("order.events.v1"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!found && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    var envelope = json.readTree(record.value());
                    if (codOrder.toString().equals(envelope.path("aggregate_id").asText())
                            && "order.confirmed".equals(envelope.path("event_type").asText())) {
                        assertEquals(codOrder.toString(), envelope.path("payload").path("order_id").asText());
                        assertNotNull(record.headers().lastHeader("event_id"));
                        found = true;
                    }
                }
            }
        }
        assertTrue(found, "Order confirmed envelope was not published to Kafka");
    }

    private void send(String topic, UUID key, String type, String payload) throws Exception {
        var record = new ProducerRecord<String, String>(topic, key.toString(), payload);
        record.headers().add("event_id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("event_type", type.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).get(10, TimeUnit.SECONDS);
    }

    private static void await(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(100);
        }
        fail("Kafka event was not applied within 20 seconds");
    }

    private String request(UUID group, UUID order, UUID buyer, String method) {
        UUID shop = UuidV7.generate();
        return json.writeValueAsString(Map.of("checkout_group_id", group.toString(),
                "buyer", Map.of("user_id", buyer.toString(), "email", "buyer@example.test"),
                "payment_method", method, "reservation_expires_at", Instant.now().plusSeconds(900).toString(),
                "address_snapshot", Map.of("recipient_name", "Buyer", "phone", "0123456789", "line1", "Street",
                        "ward", "Ward", "district", "District", "province", "Province"),
                "orders", List.of(Map.of("order_id", order.toString(), "reservation_id", UuidV7.generate().toString(),
                        "shop", Map.of("shop_id", shop.toString(), "shop_name", "Shop"),
                        "items", List.of(Map.of("order_item_id", UuidV7.generate().toString(),
                                "product_id", UuidV7.generate().toString(), "sku_id", UuidV7.generate().toString(),
                                "title_snapshot", "Product", "unit_price", 1000, "quantity", 1,
                                "line_total", 1000, "tax_rate_bps", 500, "tax_amount", 50,
                                "discount_allocated", 100)),
                        "amounts", Map.of("subtotal", 1000, "shop_discount", 100, "platform_discount", 0,
                                "shipping_fee", 20, "freeship_discount", 10, "discount", 100,
                                "tax", 50, "grand_total", 910),
                        "applied_vouchers", List.of(Map.of("voucher_id", UuidV7.generate().toString(),
                                "scope", "SHOP", "code", "SAVE", "discount_amount", 100),
                                Map.of("voucher_id", UuidV7.generate().toString(), "scope", "FREESHIP",
                                        "code", "FREE", "discount_amount", 10))))));
    }
}
