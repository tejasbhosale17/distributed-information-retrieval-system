ALTER TABLE dead_letter_events
    ADD COLUMN job_attempt integer NOT NULL DEFAULT 0 CHECK (job_attempt >= 0);

UPDATE dead_letter_events
SET job_attempt = CASE
    WHEN jsonb_typeof(payload->'jobAttempt') = 'number' THEN
        CASE WHEN (payload->>'jobAttempt')::numeric BETWEEN 1 AND 2147483647
                  AND trunc((payload->>'jobAttempt')::numeric) = (payload->>'jobAttempt')::numeric
             THEN (payload->>'jobAttempt')::numeric::integer
             ELSE 0 END
    ELSE 0
END;

ALTER TABLE dead_letter_events DROP CONSTRAINT dead_letter_events_source_topic_event_id_key;
ALTER TABLE dead_letter_events
    ADD CONSTRAINT dead_letter_events_source_event_attempt_key UNIQUE (source_topic, event_id, job_attempt);
