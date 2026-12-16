package com.taca.order.integration;

import com.taca.order.persistence.UuidBinary;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(name = "order.phase3.enabled", havingValue = "true")
public class OrderOutboxPublisher {
    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final String topic;
    private final String invoiceTopic;

    @org.springframework.beans.factory.annotation.Autowired
    public OrderOutboxPublisher(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka, ObjectMapper json,
                                @Value("${order.kafka.order-events-topic}") String topic,
                                @Value("${order.kafka.invoice-events-topic:invoice.events.v1}") String invoiceTopic) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.json = json;
        this.topic = topic;
        this.invoiceTopic = invoiceTopic;
    }

    OrderOutboxPublisher(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka, ObjectMapper json, String topic) {
        this(jdbc, kafka, json, topic, "invoice.events.v1");
    }

    @Scheduled(fixedDelayString = "${order.phase3.poll-ms:5000}")
    public void publish() {
        for (Event event : jdbc.query("SELECT event_id,aggregate_type,aggregate_id,event_type,schema_version,payload,occurred_at FROM outbox_events WHERE published_at IS NULL AND dlq_at IS NULL "
                        + "AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) "
                        + "AND (claim_until IS NULL OR claim_until<NOW(6)) ORDER BY occurred_at LIMIT 50",
                (rs, n) -> new Event(UuidBinary.decode(rs.getBytes(1)), rs.getString(2),
                        UuidBinary.decode(rs.getBytes(3)), rs.getString(4), rs.getInt(5),
                        rs.getString(6), rs.getTimestamp(7).toInstant()))) {
            UUID claim = UUID.randomUUID();
            int claimed = jdbc.update("UPDATE outbox_events SET claim_token=?,claim_until=DATE_ADD(NOW(6), INTERVAL 30 SECOND) "
                            + "WHERE event_id=? AND published_at IS NULL AND dlq_at IS NULL "
                            + "AND (next_attempt_at IS NULL OR next_attempt_at<=NOW(6)) "
                            + "AND (claim_until IS NULL OR claim_until<NOW(6))",
                    UuidBinary.encode(claim), UuidBinary.encode(event.id()));
            if (claimed == 0) continue;
            try {
                String envelope = encodeEnvelope(json, event.id(), event.aggregateType(), event.aggregateId(),
                        event.type(), event.version(), event.payload(), event.occurredAt());
                ProducerRecord<String, String> record = new ProducerRecord<>(event.type().startsWith("invoice.") ? invoiceTopic : topic, event.aggregateId().toString(),
                        envelope);
                record.headers().add("event_id", event.id().toString().getBytes(StandardCharsets.UTF_8));
                record.headers().add("event_type", event.type().getBytes(StandardCharsets.UTF_8));
                record.headers().add("schema_version", Integer.toString(event.version()).getBytes(StandardCharsets.UTF_8));
                kafka.send(record).get(5, TimeUnit.SECONDS);
                jdbc.update("UPDATE outbox_events SET published_at=NOW(6),last_error=NULL,claim_token=NULL,claim_until=NULL "
                                + "WHERE event_id=? AND claim_token=? AND published_at IS NULL",
                        UuidBinary.encode(event.id()), UuidBinary.encode(claim));
            } catch (Exception ex) {
                jdbc.update("UPDATE outbox_events SET attempt_count=attempt_count+1,last_error='PUBLISH_FAILED',"
                                + "dlq_at=IF(attempt_count>=10,NOW(6),NULL),"
                                + "next_attempt_at=DATE_ADD(NOW(6),INTERVAL LEAST(300,POW(2,LEAST(attempt_count,8))) SECOND),"
                                + "claim_token=NULL,claim_until=NULL WHERE event_id=? AND claim_token=? AND published_at IS NULL",
                        UuidBinary.encode(event.id()), UuidBinary.encode(claim));
            }
        }
    }

    static String encodeEnvelope(ObjectMapper json, UUID id, String aggregateType, UUID aggregateId,
                                 String type, int version, String payload, Instant occurredAt) {
        return json.writeValueAsString(Map.of(
                "event_id", id.toString(), "schema_version", version, "event_type", type,
                "occurred_at", occurredAt.toString(), "aggregate_type", aggregateType,
                "aggregate_id", aggregateId.toString(), "payload", json.readTree(payload)));
    }

    private record Event(UUID id, String aggregateType, UUID aggregateId, String type,
                         int version, String payload, Instant occurredAt) { }
}
