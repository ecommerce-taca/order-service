package com.taca.order.cancel;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.taca.order.domain.OrderStatus;
import com.taca.order.domain.UuidV7;
import com.taca.order.integration.InventoryEventConsumer;
import com.taca.order.integration.OrderCompensation;
import com.taca.order.integration.PaymentEventConsumer;
import com.taca.order.internal.InternalOrderController;
import com.taca.order.internal.OrderRequestException;
import com.taca.order.persistence.OrderRepository;
import com.taca.order.persistence.UuidBinary;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.lang.NonNull;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@SpringBootTest(properties = {"server.port=0", "spring.config.import=", "order.security.internal-token=test-token"})
class OrderVoucherRecalcConcurrencyIT {
    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    private static final UUID TEST_BUYER = UuidV7.generate();

    @Autowired DataSource dataSource;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate tx;
    @Autowired OrderRepository repository;
    @Autowired OrderCompensation compensation;
    @Autowired OrderCancellationService cancellationService;
    @Autowired InternalOrderController internalController;
    @Autowired ObjectMapper json;

    @Test
    void explainUsesGroupIndexForLockedRequestQuery() {
        List<UUID> syntheticGroups = new ArrayList<>();
        try {
            for (int i = 0; i < 40; i++) {
                UUID group = UuidV7.generate();
                UUID order = UuidV7.generate();
                syntheticGroups.add(group);
                createGroup(group, List.of(order), "VNPAY");
                jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id=?", UuidBinary.encode(order));
                compensation.scheduleVoucherRecalc(group, order, Instant.now());
            }
            jdbc.execute("ANALYZE TABLE voucher_recalc_requests");
            var plan = jdbc.queryForList(
                    "EXPLAIN SELECT order_id,status,request_snapshot FROM voucher_recalc_requests "
                            + "WHERE checkout_group_id=? ORDER BY order_id FOR UPDATE",
                    UuidBinary.encode(syntheticGroups.getFirst()));
            assertFalse(plan.isEmpty());
            var row = plan.getFirst();
            String type = String.valueOf(row.get("type"));
            String key = String.valueOf(row.get("key"));
            String extra = String.valueOf(row.get("Extra"));
            assertNotEquals("ALL", type, "Expected indexed lookup instead of full table scan: " + row);
            assertEquals("ix_recalc_group", key, "Expected ix_recalc_group to be used: " + row);
            assertFalse(extra.contains("Using filesort"), "Unexpected filesort on index scan: " + row);
        } finally {
            for (UUID group : syntheticGroups) {
                jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id=?", UuidBinary.encode(group));
            }
        }
    }

    @Test
    void voucherRecalcBoundariesUseReadCommittedIsolation() throws Exception {
        assertReadCommittedAnnotation(OrderCancellationService.class.getMethod(
                "cancel", UUID.class, UUID.class, UUID.class, boolean.class, String.class, String.class, long.class));
        assertReadCommittedAnnotation(OrderCompensation.class.getMethod(
                "cancelGroup", UUID.class, String.class, UUID.class));
        assertReadCommittedAnnotation(OrderCompensation.class.getMethod(
                "cancelGroup", UUID.class, String.class, UUID.class, UUID.class));
        assertReadCommittedAnnotation(OrderCompensation.class.getMethod(
                "scheduleVoucherRecalc", UUID.class, UUID.class, Instant.class));
        assertReadCommittedAnnotation(PaymentEventConsumer.class.getMethod("receive", ConsumerRecord.class));
        assertReadCommittedAnnotation(InventoryEventConsumer.class.getMethod("receive", ConsumerRecord.class));

        // Verify VoucherRecalcWorker actually executes MySQL transactions under READ-COMMITTED.
        UUID group = UuidV7.generate();
        UUID order = UuidV7.generate();
        try {
            createGroup(group, List.of(order), "VNPAY");
            jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id=?", UuidBinary.encode(order));
            compensation.scheduleVoucherRecalc(group, order, Instant.now());

            AtomicReference<String> seenIsolation = new AtomicReference<>();
            JdbcTemplate inspectingJdbc = new JdbcTemplate(dataSource) {
                @Override
                public <T> List<T> query(@NonNull String sql, @NonNull RowMapper<T> rowMapper, Object... args) {
                    if (sql.contains("FROM voucher_recalc_requests") && sql.contains("FOR UPDATE")) {
                        seenIsolation.set(super.queryForObject("SELECT @@transaction_isolation", String.class));
                    }
                    return super.query(sql, rowMapper, args);
                }
            };
            CheckoutRecalcClient checkout = mock(CheckoutRecalcClient.class);
            VoucherRecalcWorker worker = new VoucherRecalcWorker(inspectingJdbc, checkout, tx, json);
            worker.applyInTransaction(order, group, recalcResult(group, List.of()));
            assertEquals("READ-COMMITTED", seenIsolation.get());
        } finally {
            jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id=?", UuidBinary.encode(group));
        }
    }

    /**
     * Test A — Reproduces the exact scenario that triggered ERROR 1213 on REPEATABLE READ:
     * two brand-new adjacent UUIDv7 checkout groups with no existing rows in voucher_recalc_requests
     * and no separator row both execute SELECT ... FOR UPDATE on ix_recalc_group before either INSERTs.
     */
    @Test
    void twoNewUuidV7GroupsSchedulingConcurrentlyDoNotDeadlock() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < 5; round++) {
                UUID g1 = UuidV7.generate(), o1 = UuidV7.generate();
                UUID g2 = UuidV7.generate(), o2 = UuidV7.generate();
                try {
                    createGroup(g1, List.of(o1), "VNPAY");
                    createGroup(g2, List.of(o2), "VNPAY");
                    jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id IN (?,?)",
                            UuidBinary.encode(o1), UuidBinary.encode(o2));

                    CyclicBarrier afterSelectForUpdate = new CyclicBarrier(2);
                    TransactionTemplate rcTx = readCommittedTx();
                    JdbcTemplate barrierJdbc = new JdbcTemplate(dataSource) {
                        @Override
                        public <T> List<T> query(@NonNull String sql, @NonNull RowMapper<T> rowMapper, Object... args) {
                            List<T> result = super.query(sql, rowMapper, args);
                            if (sql.contains("FROM voucher_recalc_requests") && sql.contains("FOR UPDATE")) {
                                String iso = super.queryForObject("SELECT @@transaction_isolation", String.class);
                                assertEquals("READ-COMMITTED", iso, "Scheduler must run under READ-COMMITTED");
                                try {
                                    afterSelectForUpdate.await(5, TimeUnit.SECONDS);
                                } catch (Exception ex) {
                                    throw new IllegalStateException("Barrier failed", ex);
                                }
                            }
                            return result;
                        }
                    };
                    OrderCompensation barrierComp = new OrderCompensation(barrierJdbc, repository, json);

                    Future<?> f1 = pool.submit(() -> {
                        rcTx.executeWithoutResult(s -> barrierComp.scheduleVoucherRecalc(g1, o1, Instant.now()));
                        return null;
                    });
                    Future<?> f2 = pool.submit(() -> {
                        rcTx.executeWithoutResult(s -> barrierComp.scheduleVoucherRecalc(g2, o2, Instant.now()));
                        return null;
                    });

                    f1.get(10, TimeUnit.SECONDS);
                    f2.get(10, TimeUnit.SECONDS);

                    assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", g1), "round=" + round);
                    assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", g2), "round=" + round);
                    String s1 = jdbc.queryForObject(
                            "SELECT request_snapshot FROM voucher_recalc_requests WHERE order_id=?",
                            String.class, UuidBinary.encode(o1));
                    String s2 = jdbc.queryForObject(
                            "SELECT request_snapshot FROM voucher_recalc_requests WHERE order_id=?",
                            String.class, UuidBinary.encode(o2));
                    assertTrue(covers(s1, List.of(o1)));
                    assertFalse(covers(s1, List.of(o2)));
                    assertTrue(covers(s2, List.of(o2)));
                    assertFalse(covers(s2, List.of(o1)));
                } finally {
                    jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id IN (?,?)",
                            UuidBinary.encode(g1), UuidBinary.encode(g2));
                }
            }

            // Also verify concurrent calls through the real Spring-proxied OrderCancellationService.cancel().
            UUID g3 = UuidV7.generate(), o3 = UuidV7.generate();
            UUID g4 = UuidV7.generate(), o4 = UuidV7.generate();
            try {
                createGroup(g3, List.of(o3), "VNPAY");
                createGroup(g4, List.of(o4), "VNPAY");
                CyclicBarrier start = new CyclicBarrier(2);
                Future<?> f3 = pool.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    cancellationService.cancel(o3, TEST_BUYER, null, false, "new-g3-" + o3, "Changed mind", 0);
                    return null;
                });
                Future<?> f4 = pool.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    cancellationService.cancel(o4, TEST_BUYER, null, false, "new-g4-" + o4, "Changed mind", 0);
                    return null;
                });
                f3.get(10, TimeUnit.SECONDS);
                f4.get(10, TimeUnit.SECONDS);

                assertEquals(OrderStatus.CANCELLED, repository.findById(o3).orElseThrow().status());
                assertEquals(OrderStatus.CANCELLED, repository.findById(o4).orElseThrow().status());
                assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", g3));
                assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", g4));
            } finally {
                jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id IN (?,?)",
                        UuidBinary.encode(g3), UuidBinary.encode(g4));
            }
        }
    }

    /**
     * Test B — Two adjacent independent groups with NO separator row:
     * G2 already has a locked request row; G1 (no row yet) must not block on G2 under READ COMMITTED.
     */
    @Test
    void unrelatedGroupsDoNotBlockEachOther() throws Exception {
        UUID g1 = UuidV7.generate(), o1 = UuidV7.generate();
        UUID g2 = UuidV7.generate(), o2 = UuidV7.generate();
        try {
            createGroup(g1, List.of(o1), "VNPAY");
            createGroup(g2, List.of(o2), "VNPAY");
            jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id IN (?,?)",
                    UuidBinary.encode(o1), UuidBinary.encode(o2));
            compensation.scheduleVoucherRecalc(g2, o2, Instant.now());

            try (Connection connG2 = dataSource.getConnection();
                 Connection connG1 = dataSource.getConnection()) {
                connG2.setAutoCommit(false);
                connG1.setAutoCommit(false);
                try (var stmt = connG2.createStatement()) {
                    stmt.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED");
                }
                try (PreparedStatement ps = connG2.prepareStatement(
                        "SELECT order_id FROM voucher_recalc_requests WHERE checkout_group_id=? ORDER BY order_id FOR UPDATE")) {
                    ps.setBytes(1, UuidBinary.encode(g2));
                    try (ResultSet rs = ps.executeQuery()) {
                        assertTrue(rs.next());
                    }
                }

                try (var stmt = connG1.createStatement()) {
                    stmt.execute("SET SESSION innodb_lock_wait_timeout = 2");
                }
                SingleConnectionDataSource dsG1 = new SingleConnectionDataSource(connG1, true);
                JdbcTemplate jdbcG1 = new JdbcTemplate(dsG1);
                OrderCompensation compG1 = new OrderCompensation(jdbcG1, repository, json);
                TransactionTemplate txG1 = new TransactionTemplate(new DataSourceTransactionManager(dsG1));
                txG1.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);

                long startNanos = System.nanoTime();
                txG1.executeWithoutResult(s -> compG1.scheduleVoucherRecalc(g1, o1, Instant.now()));
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                connG1.commit();
                connG2.rollback();

                assertTrue(elapsedMs < 1500, "Scheduler for G1 blocked by unrelated adjacent group G2 for " + elapsedMs + "ms");
            }

            assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", g1));
            assertEquals(1, count("voucher_recalc_requests", "checkout_group_id", g2));
        } finally {
            jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id IN (?,?)",
                    UuidBinary.encode(g1), UuidBinary.encode(g2));
        }
    }

    /** Test C — Concurrent worker apply and scheduler on the same group obey unified lock order. */
    @Test
    void concurrentScheduleAndWorkerApplyDoNotDeadlock() throws Exception {
        TransactionTemplate rcTx = readCommittedTx();
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < 10; round++) {
                UUID group = UuidV7.generate();
                UUID first = UuidV7.generate();
                UUID second = UuidV7.generate();
                try {
                    createGroup(group, List.of(first, second), "VNPAY");
                    jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE checkout_group_id=?",
                            UuidBinary.encode(group));
                    jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id=?", UuidBinary.encode(first));
                    compensation.scheduleVoucherRecalc(group, first, Instant.now());

                    JsonNode resultForFirst = recalcResult(group, List.of(orderAmountEntry(second, 15)));
                    CheckoutRecalcClient checkout = mock(CheckoutRecalcClient.class);
                    when(checkout.recalculate(any(), anyString(), anyString())).thenReturn(resultForFirst);
                    VoucherRecalcWorker worker = new VoucherRecalcWorker(jdbc, checkout, tx, json);

                    // Hold an X-lock on the group's orders so both threads collide on lock acquisition.
                    try (Connection lockConn = dataSource.getConnection()) {
                        lockConn.setAutoCommit(false);
                        try (PreparedStatement ps = lockConn.prepareStatement(
                                "SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE")) {
                            ps.setBytes(1, UuidBinary.encode(group));
                            try (ResultSet rs = ps.executeQuery()) {
                                assertTrue(rs.next());
                            }
                        }

                        CountDownLatch started = new CountDownLatch(2);
                        Future<?> workerFuture = pool.submit(() -> {
                            started.countDown();
                            worker.applyInTransaction(first, group, resultForFirst);
                            return null;
                        });
                        Future<?> schedulerFuture = pool.submit(() -> {
                            started.countDown();
                            rcTx.executeWithoutResult(s -> {
                                jdbc.query("SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE",
                                        (rs, r) -> UuidBinary.decode(rs.getBytes(1)), UuidBinary.encode(group));
                                jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id=?", UuidBinary.encode(second));
                                compensation.scheduleVoucherRecalc(group, second, Instant.now());
                            });
                            return null;
                        });

                        assertTrue(started.await(5, TimeUnit.SECONDS));
                        awaitContention();
                        lockConn.commit();

                        workerFuture.get(10, TimeUnit.SECONDS);
                        schedulerFuture.get(10, TimeUnit.SECONDS);
                    }

                    String secondStatus = jdbc.queryForObject(
                            "SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                            String.class, UuidBinary.encode(second));
                    String secondSnapshot = jdbc.queryForObject(
                            "SELECT request_snapshot FROM voucher_recalc_requests WHERE order_id=?",
                            String.class, UuidBinary.encode(second));
                    assertEquals("PENDING", secondStatus, "round=" + round);
                    assertTrue(covers(secondSnapshot, List.of(first, second)),
                            "round=" + round + " snapshot=" + secondSnapshot);

                    String firstStatus = jdbc.queryForObject(
                            "SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                            String.class, UuidBinary.encode(first));
                    String firstResponse = jdbc.queryForObject(
                            "SELECT response_snapshot FROM voucher_recalc_requests WHERE order_id=?",
                            String.class, UuidBinary.encode(first));
                    assertEquals("DONE", firstStatus, "round=" + round);

                    Long absorbed = jdbc.queryForObject(
                            "SELECT absorbed_amount FROM orders WHERE id=?",
                            Long.class, UuidBinary.encode(second));
                    Integer historyCount = jdbc.queryForObject(
                            "SELECT COUNT(*) FROM order_status_history WHERE order_id=? AND type='VOUCHER_ADJUSTED'",
                            Integer.class, UuidBinary.encode(second));
                    boolean superseded = json.readTree(firstResponse).path("superseded").asBoolean(false);
                    if (superseded) {
                        assertEquals(0L, absorbed, "Superseded worker must not write absorbed_amount");
                        assertEquals(0, historyCount, "Superseded worker must not write VOUCHER_ADJUSTED history");
                    } else {
                        assertEquals(15L, absorbed, "Non-superseded worker must record absorbed_amount once");
                        assertEquals(1, historyCount, "Non-superseded worker must record VOUCHER_ADJUSTED history once");
                    }
                } finally {
                    jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id=?", UuidBinary.encode(group));
                }
            }
        }
    }

    /** Test D — Concurrent buyer cancel and payment compensation preserve single covering request. */
    @Test
    void concurrentCancelAndPaymentCompensationPreserveRecalcRequest() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < 10; round++) {
                UUID group = UuidV7.generate();
                UUID a = UuidV7.generate();
                UUID b = UuidV7.generate();
                UUID lower = Arrays.compareUnsigned(UuidBinary.encode(a), UuidBinary.encode(b)) <= 0 ? a : b;
                UUID higher = lower.equals(a) ? b : a;
                try {
                    createGroup(group, List.of(lower, higher), "VNPAY");

                    try (Connection lockConn = dataSource.getConnection()) {
                        lockConn.setAutoCommit(false);
                        try (PreparedStatement ps = lockConn.prepareStatement(
                                "SELECT id FROM orders WHERE checkout_group_id=? ORDER BY id FOR UPDATE")) {
                            ps.setBytes(1, UuidBinary.encode(group));
                            try (ResultSet rs = ps.executeQuery()) {
                                assertTrue(rs.next());
                            }
                        }

                        CountDownLatch started = new CountDownLatch(2);
                        Future<Throwable> cancelFuture = pool.submit(() -> {
                            started.countDown();
                            try {
                                cancellationService.cancel(higher, TEST_BUYER, null, false,
                                        "race-cancel-" + higher, "Changed mind", 0);
                                return null;
                            } catch (Throwable ex) {
                                return ex;
                            }
                        });
                        Future<Throwable> compFuture = pool.submit(() -> {
                            started.countDown();
                            try {
                                compensation.cancelGroup(group, "FAILED", null);
                                return null;
                            } catch (Throwable ex) {
                                return ex;
                            }
                        });

                        assertTrue(started.await(5, TimeUnit.SECONDS));
                        awaitContention();
                        lockConn.commit();

                        Throwable cancelErr = cancelFuture.get(10, TimeUnit.SECONDS);
                        Throwable compErr = compFuture.get(10, TimeUnit.SECONDS);

                        assertAllowedConcurrencyOutcome("cancel", cancelErr, round);
                        assertAllowedConcurrencyOutcome("compensation", compErr, round);
                        assertTrue(cancelErr == null || compErr == null,
                                "round=" + round + " both failed: cancel=" + cancelErr + " comp=" + compErr);
                    }

                    assertEquals(OrderStatus.CANCELLED, repository.findById(lower).orElseThrow().status(), "round=" + round);
                    assertEquals(OrderStatus.CANCELLED, repository.findById(higher).orElseThrow().status(), "round=" + round);
                    List<String> snapshots = jdbc.queryForList(
                            "SELECT request_snapshot FROM voucher_recalc_requests WHERE checkout_group_id=?",
                            String.class, UuidBinary.encode(group));
                    assertEquals(1, snapshots.size(), "round=" + round + " expected exactly 1 recalc request");
                    assertTrue(covers(snapshots.getFirst(), List.of(lower, higher)),
                            "round=" + round + " snapshot=" + snapshots.getFirst());
                } finally {
                    jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id=?", UuidBinary.encode(group));
                }
            }
        }
    }

    /** Test E — Rollback after checkout-service succeeded followed by idempotent retry. */
    @Test
    void retryAfterCheckoutSuccessAndWorkerApplyRollbackIsIdempotent() {
        UUID group = UuidV7.generate();
        UUID first = UuidV7.generate();
        UUID second = UuidV7.generate();
        try {
            createGroup(group, List.of(first, second), "VNPAY");
            jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS' WHERE checkout_group_id=?",
                    UuidBinary.encode(group));
            jdbc.update("UPDATE orders SET status='CANCELLED' WHERE id=?", UuidBinary.encode(first));
            compensation.scheduleVoucherRecalc(group, first, Instant.now());

            List<String> seenKeys = new CopyOnWriteArrayList<>();
            Map<String, JsonNode> checkoutCache = new ConcurrentHashMap<>();
            CheckoutRecalcClient fakeCheckout = mock(CheckoutRecalcClient.class);
            when(fakeCheckout.recalculate(any(UUID.class), anyString(), anyString())).thenAnswer(inv -> {
                UUID g = inv.getArgument(0);
                String key = inv.getArgument(1);
                seenKeys.add(key);
                return checkoutCache.computeIfAbsent(g + ":" + key,
                        ignored -> recalcResult(group, List.of(orderAmountEntry(second, 25))));
            });

            AtomicBoolean failOnce = new AtomicBoolean(true);
            JdbcTemplate failingJdbc = new JdbcTemplate(dataSource) {
                @Override
                public int update(@NonNull String sql, Object... args) {
                    if (sql.startsWith("UPDATE voucher_recalc_requests SET status='DONE'")
                            && failOnce.compareAndSet(true, false)) {
                        throw new IllegalStateException("Simulated crash before committing DONE");
                    }
                    return super.update(sql, args);
                }
            };

            VoucherRecalcWorker worker = new VoucherRecalcWorker(failingJdbc, fakeCheckout, tx, json);
            worker.process();

            assertEquals("PENDING", jdbc.queryForObject(
                    "SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                    String.class, UuidBinary.encode(first)));
            assertEquals(1, jdbc.queryForObject(
                    "SELECT attempt_count FROM voucher_recalc_requests WHERE order_id=?",
                    Integer.class, UuidBinary.encode(first)));
            assertEquals(0L, jdbc.queryForObject(
                    "SELECT absorbed_amount FROM orders WHERE id=?",
                    Long.class, UuidBinary.encode(second)));
            assertEquals(0, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM order_status_history WHERE order_id=? AND type='VOUCHER_ADJUSTED'",
                    Integer.class, UuidBinary.encode(second)));

            jdbc.update("UPDATE voucher_recalc_requests SET next_attempt_at=NULL WHERE order_id=?",
                    UuidBinary.encode(first));
            worker.process();

            assertEquals(2, seenKeys.size());
            assertEquals("cancel-" + first, seenKeys.get(0));
            assertEquals(seenKeys.get(0), seenKeys.get(1));
            assertEquals("DONE", jdbc.queryForObject(
                    "SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                    String.class, UuidBinary.encode(first)));
            assertEquals(25L, jdbc.queryForObject(
                    "SELECT absorbed_amount FROM orders WHERE id=?",
                    Long.class, UuidBinary.encode(second)));
            assertEquals(1, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM order_status_history WHERE order_id=? AND type='VOUCHER_ADJUSTED'",
                    Integer.class, UuidBinary.encode(second)));
        } finally {
            jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id=?", UuidBinary.encode(group));
        }
    }

    /**
     * Test F — 3-order group (A, B, C): R1 covers [A], R2 covers [A, B], C stays active.
     * Processing R2 first writes absorbed_amount/history on C; processing stale R1 second must
     * mark R1 superseded without overwriting or losing C's valid adjustment/history.
     */
    @Test
    void fullGroupRequestSupersedesPartialRequestRegardlessOfProcessingOrder() {
        UUID group = UuidV7.generate();
        UUID orderA = UuidV7.generate();
        UUID orderB = UuidV7.generate();
        UUID orderC = UuidV7.generate();
        UUID payment = UUID.randomUUID();
        try {
            createGroup(group, List.of(orderA, orderB, orderC), "VNPAY");
            jdbc.update("UPDATE payment_create_intents SET status='CREATED',payment_id=? WHERE checkout_group_id=?",
                    UuidBinary.encode(payment), UuidBinary.encode(group));
            jdbc.update("UPDATE orders SET status='CONFIRMED',payment_status='SUCCESS',payment_id=? WHERE checkout_group_id=?",
                    UuidBinary.encode(payment), UuidBinary.encode(group));

            cancellationService.cancel(orderA, TEST_BUYER, null, false, "partial-" + orderA, "Changed mind", 0);
            cancellationService.cancel(orderB, TEST_BUYER, null, false, "full-" + orderB, "Changed mind", 0);
            assertEquals(2, count("voucher_recalc_requests", "checkout_group_id", group));

            JsonNode resultForR2 = recalcResult(group, List.of(orderAmountEntry(orderC, 40)));
            JsonNode staleResultForR1 = recalcResult(group, List.of(
                    orderAmountEntry(orderB, 99), orderAmountEntry(orderC, 77)));
            CheckoutRecalcClient checkout = mock(CheckoutRecalcClient.class);
            when(checkout.recalculate(any(), anyString(), anyString())).thenReturn(resultForR2);
            VoucherRecalcWorker worker = new VoucherRecalcWorker(jdbc, checkout, tx, json);

            // Process R2 ([A, B], remaining=[C]) FIRST.
            worker.applyInTransaction(orderB, group, resultForR2);
            assertEquals("DONE", jdbc.queryForObject(
                    "SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                    String.class, UuidBinary.encode(orderB)));
            assertEquals("PENDING", jdbc.queryForObject(
                    "SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                    String.class, UuidBinary.encode(orderA)));
            assertEquals(40L, jdbc.queryForObject(
                    "SELECT absorbed_amount FROM orders WHERE id=?",
                    Long.class, UuidBinary.encode(orderC)));
            assertEquals(1, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM order_status_history WHERE order_id=? AND type='VOUCHER_ADJUSTED'",
                    Integer.class, UuidBinary.encode(orderC)));

            // Process stale R1 ([A], remaining=[B, C]) SECOND.
            worker.applyInTransaction(orderA, group, staleResultForR1);
            assertEquals("DONE", jdbc.queryForObject(
                    "SELECT status FROM voucher_recalc_requests WHERE order_id=?",
                    String.class, UuidBinary.encode(orderA)));
            String r1Response = jdbc.queryForObject(
                    "SELECT response_snapshot FROM voucher_recalc_requests WHERE order_id=?",
                    String.class, UuidBinary.encode(orderA));
            assertTrue(json.readTree(r1Response).path("superseded").asBoolean(false));
            // Order C's valid adjustment and history from R2 must be preserved untouched.
            assertEquals(40L, jdbc.queryForObject(
                    "SELECT absorbed_amount FROM orders WHERE id=?",
                    Long.class, UuidBinary.encode(orderC)));
            assertEquals(1, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM order_status_history WHERE order_id=? AND type='VOUCHER_ADJUSTED'",
                    Integer.class, UuidBinary.encode(orderC)));
            // Cancelled order B must not receive stale adjustment.
            assertEquals(0L, jdbc.queryForObject(
                    "SELECT absorbed_amount FROM orders WHERE id=?",
                    Long.class, UuidBinary.encode(orderB)));
            assertEquals(0, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM order_status_history WHERE order_id=? AND type='VOUCHER_ADJUSTED'",
                    Integer.class, UuidBinary.encode(orderB)));
            assertEquals(2, count("voucher_recalc_requests", "checkout_group_id", group));
        } finally {
            jdbc.update("DELETE FROM voucher_recalc_requests WHERE checkout_group_id=?", UuidBinary.encode(group));
        }
    }

    private TransactionTemplate readCommittedTx() {
        TransactionTemplate rc = new TransactionTemplate(tx.getTransactionManager());
        rc.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        return rc;
    }

    private void assertReadCommittedAnnotation(Method method) {
        Transactional ann = AnnotationUtils.findAnnotation(method, Transactional.class);
        assertNotNull(ann, "Missing @Transactional on " + method);
        assertEquals(Isolation.READ_COMMITTED, ann.isolation(), "Expected READ_COMMITTED on " + method);
    }

    private void awaitContention() throws InterruptedException {
        // Container test user lacks PROCESS privilege for information_schema.INNODB_TRX.
        Thread.sleep(150);
    }

    private void assertAllowedConcurrencyOutcome(String actor, Throwable err, int round) {
        if (err == null) return;
        if (err instanceof OrderRequestException ore && "ORDER_VERSION_CONFLICT".equals(ore.code())) return;
        if (err instanceof IllegalStateException ise && ise.getMessage() != null
                && ise.getMessage().contains("Order version changed")) return;
        fail("round=" + round + " unexpected " + actor + " error: " + err, err);
    }

    private boolean covers(String snapshot, List<UUID> expected) {
        if (snapshot == null || snapshot.isBlank()) return false;
        List<String> actual = new ArrayList<>();
        json.readTree(snapshot).path("cancelled_order_ids").forEach(n -> actual.add(n.asText()));
        for (UUID id : expected) {
            if (!actual.contains(id.toString())) return false;
        }
        return true;
    }

    private JsonNode recalcResult(UUID group, List<Map<String, Object>> orders) {
        return json.readTree(json.writeValueAsString(Map.of(
                "checkout_group_id", group.toString(),
                "orders", orders)));
    }

    private Map<String, Object> orderAmountEntry(UUID orderId, long absorbedAmount) {
        return Map.of(
                "order_id", orderId.toString(),
                "absorbed_amount", absorbedAmount,
                "amounts", Map.of(
                        "subtotal", 1000,
                        "shop_discount", 100,
                        "platform_discount", 0,
                        "shipping_fee", 20,
                        "freeship_discount", 10,
                        "discount", 100,
                        "tax", 50,
                        "grand_total", 910));
    }

    private void createGroup(UUID group, List<UUID> orderIds, String method) {
        List<Map<String, Object>> children = orderIds.stream().map(this::child).toList();
        String body = json.writeValueAsString(Map.of(
                "checkout_group_id", group.toString(),
                "buyer", Map.of("user_id", TEST_BUYER.toString(), "email", "buyer@example.test"),
                "payment_method", method,
                "reservation_expires_at", Instant.now().plusSeconds(900).toString(),
                "address_snapshot", Map.of("recipient_name", "Buyer", "phone", "0123456789",
                        "line1", "Street", "ward", "Ward", "district", "District", "province", "Province"),
                "orders", children));
        internalController.create("test-token", group.toString(), body);
    }

    private Map<String, Object> child(UUID order) {
        UUID shop = UuidV7.generate();
        return Map.of(
                "order_id", order.toString(),
                "reservation_id", UuidV7.generate().toString(),
                "shop", Map.of("shop_id", shop.toString(), "shop_name", "Shop"),
                "items", List.of(Map.of(
                        "order_item_id", UuidV7.generate().toString(),
                        "product_id", UuidV7.generate().toString(),
                        "sku_id", UuidV7.generate().toString(),
                        "title_snapshot", "Product",
                        "unit_price", 1000,
                        "quantity", 1,
                        "line_total", 1000,
                        "tax_rate_bps", 500,
                        "tax_amount", 50,
                        "discount_allocated", 100)),
                "amounts", Map.of(
                        "subtotal", 1000,
                        "shop_discount", 100,
                        "platform_discount", 0,
                        "shipping_fee", 20,
                        "freeship_discount", 10,
                        "discount", 100,
                        "tax", 50,
                        "grand_total", 910),
                "applied_vouchers", List.of(
                        Map.of("voucher_id", UuidV7.generate().toString(), "scope", "SHOP",
                                "code", "SAVE", "discount_amount", 100),
                        Map.of("voucher_id", UuidV7.generate().toString(), "scope", "FREESHIP",
                                "code", "FREE", "discount_amount", 10)));
    }

    private int count(String table, String column, UUID id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE " + column + " = ?",
                Integer.class, UuidBinary.encode(id));
    }
}
