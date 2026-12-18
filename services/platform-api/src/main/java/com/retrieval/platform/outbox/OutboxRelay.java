package com.retrieval.platform.outbox;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final long MAX_BACKOFF_MS = 300_000;

    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;
    private final String topic;
    private final long sendTimeoutMs;

    public OutboxRelay(JdbcTemplate db, KafkaTemplate<String, String> kafka,
                       @Value("${ingestion.outbox.topic:document.ingestion.requested.v1}") String topic,
                       @Value("${ingestion.outbox.send-timeout-ms:5000}") long sendTimeoutMs) {
        if (sendTimeoutMs <= 0) {
            throw new IllegalArgumentException("ingestion.outbox.send-timeout-ms must be positive");
        }
        this.db = db;
        this.kafka = kafka;
        this.topic = topic;
        this.sendTimeoutMs = sendTimeoutMs;
    }

    @Scheduled(fixedDelayString = "${ingestion.outbox.poll-ms:1000}")
    @Transactional
    public void relay() {
        List<Event> events = db.query("""
                SELECT e.id, e.aggregate_id, e.partition_key, e.document_version,
                       e.job_id, e.payload::text, e.publish_attempt
                FROM outbox_events e
                WHERE e.published_at IS NULL
                  AND (e.next_publish_attempt_at IS NULL OR e.next_publish_attempt_at <= now())
                  AND NOT EXISTS (
                    SELECT 1 FROM outbox_events prior
                    WHERE prior.aggregate_id = e.aggregate_id
                      AND prior.published_at IS NULL
                      AND (prior.document_version, prior.created_at, prior.id)
                          < (e.document_version, e.created_at, e.id)
                  )
                ORDER BY e.created_at, e.id
                LIMIT 1 FOR UPDATE OF e SKIP LOCKED
                """, (rs, row) -> new Event(
                rs.getObject("id", UUID.class), rs.getObject("aggregate_id", UUID.class),
                rs.getObject("partition_key", UUID.class), rs.getInt("document_version"),
                rs.getObject("job_id", UUID.class), rs.getString("payload"),
                rs.getInt("publish_attempt")));
        if (events.isEmpty()) {
            return;
        }
        Event event = events.getFirst();
        String failure = null;
        try {
            kafka.send(topic, event.partitionKey().toString(), event.payload())
                    .get(sendTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            failure = "KAFKA_SEND_INTERRUPTED";
        } catch (TimeoutException ex) {
            failure = "KAFKA_SEND_TIMEOUT";
        } catch (ExecutionException | RuntimeException ex) {
            failure = "KAFKA_SEND_FAILED";
        }

        if (failure != null) {
            long backoffMs = retryDelayMs(event.publishAttempt());
            db.update("""
                    UPDATE outbox_events
                    SET publish_attempt = LEAST(publish_attempt::bigint + 1, 2147483647)::integer,
                        next_publish_attempt_at = now() + (? * interval '1 millisecond'),
                        last_error = ?
                    WHERE id = ?
                    """, backoffMs, failure, event.id());
            log.atWarn().addKeyValue("eventId", event.id()).addKeyValue("reason", failure)
                    .addKeyValue("retryDelayMs", backoffMs).log("Outbox publication deferred");
            return;
        }

        db.update("""
                UPDATE outbox_events
                SET published_at = now(),
                    publish_attempt = LEAST(publish_attempt::bigint + 1, 2147483647)::integer,
                    next_publish_attempt_at = NULL, last_error = NULL
                WHERE id = ?
                """, event.id());
        int changed = db.update("""
                UPDATE ingestion_jobs SET state = 'QUEUED', updated_at = now()
                WHERE id = ? AND state = 'PENDING_OUTBOX'
                """, event.jobId());
        if (changed == 1) {
            db.update("""
                    INSERT INTO job_history(job_id, from_state, to_state, reason, attempt, occurred_at)
                    SELECT id, 'PENDING_OUTBOX', 'QUEUED', 'published to Kafka', attempt, now()
                    FROM ingestion_jobs WHERE id = ?
                    """, event.jobId());
            db.update("""
                    UPDATE documents SET status = 'QUEUED', updated_at = now()
                    WHERE id = ? AND current_version = ? AND status = 'PENDING_OUTBOX'
                    """, event.aggregateId(), event.version());
        }
    }

    private static long retryDelayMs(int attempts) {
        long ceiling = Math.min(MAX_BACKOFF_MS, 1_000L << Math.min(attempts, 9));
        return ThreadLocalRandom.current().nextLong(ceiling / 2, ceiling + 1);
    }

    private record Event(UUID id, UUID aggregateId, UUID partitionKey, int version,
                         UUID jobId, String payload, int publishAttempt) {}
}
