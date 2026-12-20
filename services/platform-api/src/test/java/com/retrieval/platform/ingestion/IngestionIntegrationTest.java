package com.retrieval.platform.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.retrieval.platform.outbox.OutboxRelay;
import com.retrieval.platform.control.ControlPlaneService;
import com.retrieval.platform.control.OpenSearchReconciliation;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

@SpringBootTest(properties = {
        "JWT_ISSUER_URI=https://issuer.example",
        "JWT_AUDIENCE=platform-api",
        "ingestion.outbox.poll-ms=600000",
        "control-plane.recovery.poll-ms=600000"
})
@AutoConfigureMockMvc
@Testcontainers
class IngestionIntegrationTest {
    private static final String BUCKET = "integration-documents";
    private static final String TOPIC = "document.ingestion.requested.v1";
    private static final String ACCESS_KEY = "integration-user";
    private static final String SECRET_KEY = "integration-password";
    private static final String DOCUMENT = """
            {"title":"First","source":"dataset","mimeType":"text/plain",
             "content":"first content","metadata":{"category":"test"}}
            """;
    private static final String SECOND_DOCUMENT = """
            {"title":"Second","source":"dataset","mimeType":"text/plain",
             "content":"second content","metadata":{"category":"updated"}}
            """;

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(
            DockerImageName.parse("postgres:16.6-alpine"));

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.8.0"));

    @Container
    static final GenericContainer<?> MINIO = new GenericContainer<>(
            DockerImageName.parse(System.getenv().getOrDefault("TEST_MINIO_IMAGE",
                    "minio/minio:RELEASE.2025-02-07T23-21-09Z")))
            .withEnv("MINIO_ROOT_USER", ACCESS_KEY)
            .withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY)
            .withCommand("server", "/data")
            .withExposedPorts(9000)
            .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("ingestion.storage.endpoint",
                () -> "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000));
        registry.add("ingestion.storage.bucket", () -> BUCKET);
        registry.add("ingestion.storage.access-key", () -> ACCESS_KEY);
        registry.add("ingestion.storage.secret-key", () -> SECRET_KEY);
    }

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired JdbcTemplate db;
    @Autowired S3Client s3;
    @Autowired OutboxRelay relay;
    @Autowired ControlPlaneService controlPlane;
    @MockBean OpenSearchReconciliation reconciler;
    @MockBean JwtDecoder jwtDecoder;
    @SpyBean ObjectStorage storage;
    @Autowired TransactionTemplate transaction;

    @BeforeEach
    void provisionDependencies() throws Exception {
        if (s3.listBuckets().buckets().stream().noneMatch(bucket -> BUCKET.equals(bucket.name()))) {
            s3.createBucket(request -> request.bucket(BUCKET));
        }
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            if (!admin.listTopics().names().get(30, TimeUnit.SECONDS).contains(TOPIC)) {
                admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1)))
                        .all().get(30, TimeUnit.SECONDS);
            }
        }
    }

    @BeforeEach
    void clearDatabase() {
        db.execute("TRUNCATE outbox_events, job_history, ingestion_jobs, "
                + "document_versions, documents, idempotency_requests RESTART IDENTITY CASCADE");
    }

    @Test
    void createReplayAndConflictPersistOnlyOneVersionAndOriginalObject() throws Exception {
        JsonNode accepted = create("create-key", DOCUMENT);
        assertThat(accepted.path("version").asInt()).isEqualTo(1);
        assertThat(accepted.path("status").asText()).isEqualTo("PENDING_OUTBOX");
        UUID id = UUID.fromString(accepted.path("documentId").asText());
        UUID job = UUID.fromString(accepted.path("jobId").asText());
        assertThat(accepted.path("statusUrl").asText()).isEqualTo("/api/v1/documents/" + id + "/status");
        assertThat(create("create-key", DOCUMENT)).isEqualTo(accepted);
        mvc.perform(post("/api/v1/documents").with(write()).contentType(MediaType.APPLICATION_JSON)
                        .header("Idempotency-Key", "create-key").content(SECOND_DOCUMENT))
                .andExpect(status().isConflict()).andExpect(jsonPath("$.error.code").value("IDEMPOTENCY_CONFLICT"));

        assertThat(count("documents")).isEqualTo(1);
        assertThat(count("document_versions")).isEqualTo(1);
        assertThat(count("ingestion_jobs")).isEqualTo(1);
        assertThat(count("outbox_events")).isEqualTo(1);
        assertThat(count("idempotency_requests")).isEqualTo(1);
        Map<String, Object> version = db.queryForMap(
                "select * from document_versions where document_id=? and version=1", id);
        assertThat(version.get("sha256")).isEqualTo(IngestionService.sha256("first content".getBytes(StandardCharsets.UTF_8)));
        assertThat(objectBytes(version.get("object_storage_key").toString())).isEqualTo("first content");
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, job))
                .isEqualTo("PENDING_OUTBOX");
        JsonNode event = json.readTree(db.queryForObject("select payload::text from outbox_events where job_id=?", String.class, job));
        assertThat(event.path("documentId").asText()).isEqualTo(id.toString());
        assertThat(event.path("payload").path("objectStorageKey").asText()).isEqualTo(version.get("object_storage_key"));

        mvc.perform(get("/api/v1/documents/{id}", id).with(read()))
                .andExpect(status().isOk()).andExpect(header().string("ETag", "\"1\""))
                .andExpect(jsonPath("$.metadata.category").value("test"));
        mvc.perform(get(accepted.path("statusUrl").asText()).with(read()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.jobId").value(job.toString()))
                .andExpect(jsonPath("$.state").value("PENDING_OUTBOX"));
    }

    @Test
    void concurrentRequestsWithSameKeyCreateOneDocument() throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> {
                start.await();
                return create("concurrent-key", DOCUMENT);
            });
            var second = executor.submit(() -> {
                start.await();
                return create("concurrent-key", DOCUMENT);
            });
            start.countDown();
            assertThat(first.get(30, TimeUnit.SECONDS)).isEqualTo(second.get(30, TimeUnit.SECONDS));
        }
        assertThat(count("documents")).isEqualTo(1);
        assertThat(count("document_versions")).isEqualTo(1);
        assertThat(count("outbox_events")).isEqualTo(1);
    }

    @Test
    void multipartUploadStoresOriginalPdfBytes() throws Exception {
        var metadata = new MockMultipartFile("document", "", MediaType.APPLICATION_JSON_VALUE,
                "{\"title\":\"PDF\",\"source\":\"dataset\",\"mimeType\":\"application/pdf\"}"
                        .getBytes(StandardCharsets.UTF_8));
        byte[] pdf = "%PDF-1.7\nexample".getBytes(StandardCharsets.UTF_8);
        var file = new MockMultipartFile("file", "example.pdf", "application/pdf", pdf);
        String response = mvc.perform(multipart("/api/v1/documents").file(metadata).file(file)
                        .with(write()).header("Idempotency-Key", "pdf-upload"))
                .andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
        UUID id = UUID.fromString(json.readTree(response).path("documentId").asText());
        String key = db.queryForObject("select object_storage_key from document_versions where document_id=?",
                String.class, id);
        assertThat(s3.getObjectAsBytes(GetObjectRequest.builder().bucket(BUCKET).key(key).build()).asByteArray())
                .isEqualTo(pdf);
    }

    @Test
    void updateAndDeleteUseVersionPreconditionsAndReplay() throws Exception {
        UUID id = UUID.fromString(create("initial", DOCUMENT).path("documentId").asText());
        String path = "/api/v1/documents/" + id;
        String response = mvc.perform(put(path).with(write()).header("Idempotency-Key", "update")
                        .header("If-Match", "\"1\"").contentType(MediaType.APPLICATION_JSON).content(SECOND_DOCUMENT))
                .andExpect(status().isAccepted()).andExpect(jsonPath("$.version").value(2))
                .andReturn().getResponse().getContentAsString();
        String replay = mvc.perform(put(path).with(write()).header("Idempotency-Key", "update")
                        .header("If-Match", "\"1\"").contentType(MediaType.APPLICATION_JSON).content(SECOND_DOCUMENT))
                .andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
        assertThat(json.readTree(replay)).isEqualTo(json.readTree(response));
        mvc.perform(put(path).with(write()).header("Idempotency-Key", "stale")
                        .header("If-Match", "\"1\"").contentType(MediaType.APPLICATION_JSON).content(DOCUMENT))
                .andExpect(status().isPreconditionFailed());
        String secondKey = db.queryForObject(
                "select object_storage_key from document_versions where document_id=? and version=2", String.class, id);
        assertThat(objectBytes(secondKey)).isEqualTo("second content");
        mvc.perform(get(path).with(read())).andExpect(status().isOk())
                .andExpect(header().string("ETag", "\"2\"")).andExpect(jsonPath("$.currentVersion").value(2));
        mvc.perform(delete(path).with(write()).header("Idempotency-Key", "delete"))
                .andExpect(status().isBadRequest());
        mvc.perform(delete(path).with(write()).header("Idempotency-Key", "delete")
                        .header("If-Match", "\"1\"")).andExpect(status().isPreconditionFailed());
        String deleted = mvc.perform(delete(path).with(write()).header("Idempotency-Key", "delete")
                        .header("If-Match", "\"2\""))
                .andExpect(status().isAccepted()).andExpect(jsonPath("$.version").value(3))
                .andReturn().getResponse().getContentAsString();
        String deleteReplay = mvc.perform(delete(path).with(write()).header("Idempotency-Key", "delete")
                        .header("If-Match", "\"2\""))
                .andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
        assertThat(json.readTree(deleteReplay)).isEqualTo(json.readTree(deleted));
        assertThat(count("document_versions")).isEqualTo(3);
        assertThat(count("ingestion_jobs")).isEqualTo(3);
        assertThat(count("outbox_events")).isEqualTo(3);
        mvc.perform(get(path).with(read())).andExpect(status().isOk()).andExpect(jsonPath("$.deleted").value(true));
        mvc.perform(get(path + "/status").with(read())).andExpect(status().isOk())
                .andExpect(jsonPath("$.documentVersion").value(3));
    }

    @Test
    void statusReturnsLeaseAndWorkerRetryFields() throws Exception {
        JsonNode accepted = create("status-fields", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        db.update("""
                UPDATE ingestion_jobs SET state='PROCESSING', attempt=2,
                       lease_owner='worker-a', lease_token=?, lease_expires_at=now()+interval '30 seconds',
                       next_attempt_at=now()+interval '5 seconds', last_error_message='lease warning'
                WHERE id=?
                """, UUID.randomUUID(), jobId);

        mvc.perform(get("/api/v1/documents/{id}/status", documentId).with(read()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.documentId").value(documentId.toString()))
                .andExpect(jsonPath("$.jobId").value(jobId.toString()))
                .andExpect(jsonPath("$.attempt").value(2))
                .andExpect(jsonPath("$.leaseExpiresAt").isNotEmpty())
                .andExpect(jsonPath("$.retryAt").isNotEmpty())
                .andExpect(jsonPath("$.lastError").value("lease warning"));
    }

    @Test
    void bulkReplayIsAtomicAndConflictingPayloadIsRejected() throws Exception {
        String bulk = "{\"documents\":[" + DOCUMENT + "," + SECOND_DOCUMENT + "],\"continueOnError\":false}";
        String result = mvc.perform(post("/api/v1/documents/bulk").with(write()).header("Idempotency-Key", "bulk")
                        .contentType(MediaType.APPLICATION_JSON).content(bulk))
                .andExpect(status().isAccepted()).andExpect(jsonPath("$.accepted.length()").value(2))
                .andReturn().getResponse().getContentAsString();
        String replay = mvc.perform(post("/api/v1/documents/bulk").with(write()).header("Idempotency-Key", "bulk")
                        .contentType(MediaType.APPLICATION_JSON).content(bulk))
                .andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
        assertThat(json.readTree(replay)).isEqualTo(json.readTree(result));
        mvc.perform(post("/api/v1/documents/bulk").with(write()).header("Idempotency-Key", "bulk")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"documents\":[" + DOCUMENT + "],\"continueOnError\":false}"))
                .andExpect(status().isConflict());
        assertThat(count("documents")).isEqualTo(2);
        assertThat(count("document_versions")).isEqualTo(2);
        assertThat(count("outbox_events")).isEqualTo(2);
    }

    @Test
    void failedSecondUploadRollsBackWholeBulkDatabaseTransaction() throws Exception {
        doAnswer(invocation -> {
            byte[] content = invocation.getArgument(1);
            if (new String(content, StandardCharsets.UTF_8).equals("second content")) {
                throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "STORAGE_UNAVAILABLE", "unavailable", true);
            }
            return invocation.callRealMethod();
        }).when(storage).put(anyString(), any(byte[].class), anyString());
        String bulk = "{\"documents\":[" + DOCUMENT + "," + SECOND_DOCUMENT + "],\"continueOnError\":false}";
        mvc.perform(post("/api/v1/documents/bulk").with(write()).header("Idempotency-Key", "failed-bulk")
                        .contentType(MediaType.APPLICATION_JSON).content(bulk))
                .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.error.code").value("STORAGE_UNAVAILABLE"));
        assertThat(count("documents")).isZero();
        assertThat(count("document_versions")).isZero();
        assertThat(count("ingestion_jobs")).isZero();
        assertThat(count("outbox_events")).isZero();
        assertThat(count("idempotency_requests")).isZero();
    }

    @Test
    void relayPublishesCommittedEnvelopeToKafkaAndUpdatesJob() throws Exception {
        JsonNode accepted = create("publish", DOCUMENT);
        String id = accepted.path("documentId").asText();
        String job = accepted.path("jobId").asText();
        String eventId = db.queryForObject("select id::text from outbox_events where job_id=?",
                String.class, UUID.fromString(job));
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "integration-" + UUID.randomUUID(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
            TopicPartition partition = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            relay.relay();
            ConsumerRecord<String, String> found = null;
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (found == null && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
                    if (json.readTree(record.value()).path("eventId").asText().equals(eventId)) {
                        found = record;
                        break;
                    }
                }

            }
            assertThat(found).as("published Kafka record").isNotNull();
            assertThat(found.key()).isEqualTo(id);
            JsonNode envelope = json.readTree(found.value());
            assertThat(envelope.path("eventType").asText()).isEqualTo("DocumentIngestionRequested");
            assertThat(envelope.path("documentVersion").asInt()).isEqualTo(1);
            assertThat(envelope.path("jobId").asText()).isEqualTo(job);
            assertThat(db.queryForObject("select published_at is not null from outbox_events where id=?",
                    Boolean.class, UUID.fromString(eventId))).isTrue();
            mvc.perform(get("/api/v1/documents/{id}/status", id).with(read()))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.state").value("QUEUED"));
        }
    }

    @Test
    void relayRetriesFailedPublishAfterBackoff() throws Exception {
        JsonNode accepted = create("retry", DOCUMENT);
        UUID job = UUID.fromString(accepted.path("jobId").asText());
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        OutboxRelay failingRelay = new OutboxRelay(db, kafka, TOPIC, 5000);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")))
                .when(kafka).send(anyString(), anyString(), anyString());

        transaction.executeWithoutResult(ignored -> failingRelay.relay());
        Map<String, Object> failed = db.queryForMap(
                "select published_at, publish_attempt, next_publish_attempt_at, last_error from outbox_events where job_id=?", job);
        assertThat(failed.get("published_at")).isNull();
        assertThat(failed.get("publish_attempt")).isEqualTo(1);
        assertThat(failed.get("next_publish_attempt_at")).isNotNull();
        assertThat(failed.get("last_error")).isEqualTo("KAFKA_SEND_FAILED");
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, job))
                .isEqualTo("PENDING_OUTBOX");
        mvc.perform(get("/api/v1/documents/{id}/status", accepted.path("documentId").asText()).with(read()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.lastError").value("KAFKA_SEND_FAILED"))
                .andExpect(jsonPath("$.retryAt").isNotEmpty());
        transaction.executeWithoutResult(ignored -> failingRelay.relay());
        assertThat(db.queryForObject("select publish_attempt from outbox_events where job_id=?", Integer.class, job))
                .isEqualTo(1);

        db.update("update outbox_events set next_publish_attempt_at=now() - interval '1 second' where job_id=?", job);
        relay.relay();
        assertThat(db.queryForObject("select published_at is not null from outbox_events where job_id=?", Boolean.class, job))
                .isTrue();
        assertThat(db.queryForObject("select publish_attempt from outbox_events where job_id=?", Integer.class, job))
                .isEqualTo(2);
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, job))
                .isEqualTo("QUEUED");
    }

    @Test
    void relayPreservesVersionOrderWhenEarlierEventIsDeferred() throws Exception {
        JsonNode first = create("ordered-create", DOCUMENT);
        UUID id = UUID.fromString(first.path("documentId").asText());
        mvc.perform(put("/api/v1/documents/{id}", id).with(write()).header("Idempotency-Key", "ordered-update")
                        .header("If-Match", "\"1\"").contentType(MediaType.APPLICATION_JSON).content(SECOND_DOCUMENT))
                .andExpect(status().isAccepted());
        db.update("update outbox_events set next_publish_attempt_at=now() + interval '1 hour' "
                + "where aggregate_id=? and document_version=1", id);

        relay.relay();
        assertThat(db.queryForObject("select count(*) from outbox_events where published_at is not null", Long.class))
                .isZero();
        db.update("update outbox_events set next_publish_attempt_at=null where aggregate_id=? and document_version=1", id);
        relay.relay();
        assertThat(db.queryForObject("select published_at is not null from outbox_events where aggregate_id=? and document_version=1",
                Boolean.class, id)).isTrue();
        assertThat(db.queryForObject("select published_at is null from outbox_events where aggregate_id=? and document_version=2",
                Boolean.class, id)).isTrue();
        assertThat(db.queryForObject("select status from documents where id=?", String.class, id))
                .isEqualTo("PENDING_OUTBOX");
        relay.relay();
        assertThat(db.queryForObject("select count(*) from outbox_events where published_at is not null", Long.class))
                .isEqualTo(2);
        assertThat(db.queryForObject("select status from documents where id=?", String.class, id)).isEqualTo("QUEUED");
    }

    @Test
    void deadLetterIsDurableIdempotentInspectableAndReplayCreatesNewJob() throws Exception {
        JsonNode accepted = create("control-dlt", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        db.update("""
                UPDATE ingestion_jobs SET state='PROCESSING', attempt=1, lease_owner='worker',
                       lease_token=?, lease_expires_at=now()+interval '1 minute' WHERE id=?
                """, UUID.randomUUID(), jobId);
        UUID dltEvent = UUID.randomUUID();
        String dlt = """
                {"schemaVersion":"1.0","eventId":"%s","eventType":"DocumentIngestionRequested",
                 "documentId":"%s","documentVersion":1,"jobId":"%s","jobAttempt":1,
                 "payload":{"operation":"UPSERT"},
                 "failure":{"component":"document-worker","stage":"PROCESSING",
                   "code":"EMBEDDING_UNAVAILABLE","message":"retry exhausted","attempt":5}}
                """.formatted(dltEvent, documentId, jobId);
        controlPlane.processingDeadLetter(dlt);
        controlPlane.processingDeadLetter(dlt);
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("FAILED");
        assertThat(db.queryForObject("select count(*) from dead_letter_events where event_id=?",
                Long.class, dltEvent)).isEqualTo(1);
        mvc.perform(get("/api/v1/control/jobs/{id}", jobId).with(controlAdmin()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("FAILED"))
                .andExpect(jsonPath("$.deadLetters[0].code").value("EMBEDDING_UNAVAILABLE"));

        Map<String, Object> replay = controlPlane.replay(jobId, "integration-admin");
        UUID replayJob = (UUID) replay.get("jobId");
        assertThat(replayJob).isNotEqualTo(jobId);
        Map<String, Object> repeatedReplay = controlPlane.replay(jobId, "integration-admin");
        assertThat(repeatedReplay.get("jobId")).isEqualTo(replayJob);
        assertThat(repeatedReplay.get("replayed")).isEqualTo(true);
        assertThat(db.queryForObject("select count(*) from ingestion_jobs where replayed_by_job_id is not null",
                Integer.class)).isEqualTo(1);
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, replayJob))
                .isEqualTo("PENDING_OUTBOX");
        assertThat(db.queryForObject("select payload->'payload'->>'operation' from outbox_events where job_id=?",
                String.class, replayJob)).isEqualTo("REINDEX");
        assertThat(db.queryForObject("select replayed_at is not null from dead_letter_events where event_id=?",
                Boolean.class, dltEvent)).isTrue();
        db.update("""
                UPDATE ingestion_jobs SET state='INDEXING', attempt=1, lease_expires_at=now()-interval '1 second'
                WHERE id=?
                """, replayJob);
        controlPlane.recoverExpiredLeases();
        assertThat(controlPlane.replay(jobId, "integration-admin").get("eventId"))
                .isEqualTo(replay.get("eventId"));
    }

    @Test
    void unmatchedControlEventDoesNotPoisonLaterValidRedelivery() throws Exception {
        JsonNode accepted = create("control-unmatched-replay", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        UUID eventId = UUID.randomUUID();
        String completion = """
                {"schemaVersion":"1.0","eventId":"%s","eventType":"DocumentProcessingCompleted",
                 "documentId":"%s","documentVersion":1,"jobId":"%s","jobAttempt":2,
                 "payload":{"operation":"UPSERT"}}
                """.formatted(eventId, documentId, jobId);

        db.update("UPDATE ingestion_jobs SET state='QUEUED', attempt=1 WHERE id=?", jobId);
        controlPlane.processingCompleted(completion);
        assertThat(db.queryForObject("select count(*) from control_event_receipts where event_id=?",
                Integer.class, eventId)).isZero();

        db.update("UPDATE ingestion_jobs SET state='PROCESSING', attempt=2 WHERE id=?", jobId);
        controlPlane.processingCompleted(completion);
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("INDEXING");
        assertThat(db.queryForObject("select count(*) from control_event_receipts where event_id=?",
                Integer.class, eventId)).isEqualTo(1);
    }

    @Test
    void staleDeadLetterAttemptIsRecordedWithoutFailingCurrentAttempt() throws Exception {
        JsonNode accepted = create("control-stale-dlt", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        db.update("UPDATE ingestion_jobs SET state='PROCESSING', attempt=2 WHERE id=?", jobId);
        String dlt = """
                {"schemaVersion":"1.0","eventId":"%s","eventType":"DocumentProcessingFailed",
                 "documentId":"%s","documentVersion":1,"jobId":"%s","jobAttempt":1,
                 "failure":{"component":"document-worker","stage":"PROCESSING",
                   "code":"OLD_ATTEMPT","message":"stale failure","attempt":5}}
                """.formatted(UUID.randomUUID(), documentId, jobId);

        controlPlane.processingDeadLetter(dlt);

        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("PROCESSING");
        assertThat(db.queryForObject("select count(*) from dead_letter_events where job_id=?",
                Integer.class, jobId)).isEqualTo(1);
    }

    @Test
    void currentAttemptDeadLetterIsNotSuppressedByEarlierAttemptWithSameEventId() throws Exception {
        JsonNode accepted = create("control-dlt-attempts", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        UUID eventId = UUID.randomUUID();
        db.update("UPDATE ingestion_jobs SET state='PROCESSING', attempt=2 WHERE id=?", jobId);
        String oldAttempt = """
                {"eventId":"%s","documentId":"%s","documentVersion":1,"jobId":"%s","jobAttempt":1,
                 "failure":{"code":"STALE","message":"old worker","attempt":1}}
                """.formatted(eventId, documentId, jobId);
        String currentAttempt = oldAttempt.replace("\"jobAttempt\":1", "\"jobAttempt\":2");

        controlPlane.processingDeadLetter(oldAttempt);
        controlPlane.processingDeadLetter(currentAttempt);
        controlPlane.processingDeadLetter(currentAttempt);

        assertThat(db.queryForObject("SELECT state FROM ingestion_jobs WHERE id=?", String.class, jobId))
                .isEqualTo("FAILED");
        assertThat(db.queryForObject("SELECT count(*) FROM dead_letter_events WHERE event_id=?",
                Integer.class, eventId)).isEqualTo(2);
    }

    @Test
    void reconciliationRollsBackJobsWhenOutboxInsertionFails() throws Exception {
        create("control-reconcile-atomicity", DOCUMENT);
        when(reconciler.versions(anyList())).thenReturn(Map.of());
        db.execute("ALTER TABLE outbox_events ADD CONSTRAINT audit_reject_outbox CHECK (false) NOT VALID");
        try {
            assertThatThrownBy(() -> controlPlane.reconcile(20, "atomicity-test", reconciler))
                    .isInstanceOf(org.springframework.dao.DataAccessException.class);
        } finally {
            db.execute("ALTER TABLE outbox_events DROP CONSTRAINT audit_reject_outbox");
        }

        assertThat(db.queryForObject("SELECT count(*) FROM ingestion_jobs WHERE job_type='REINDEX'", Integer.class))
                .isZero();
        assertThat(db.queryForObject("""
                SELECT count(*) FROM reconciliation_runs
                WHERE requested_by='atomicity-test' AND state='FAILED'
                """, Integer.class)).isEqualTo(1);
    }

    @Test
    void duplicateIndexCompletionEventsAreAppliedOnce() throws Exception {
        JsonNode accepted = create("control-duplicate-index", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        db.update("UPDATE ingestion_jobs SET state='INDEXING', attempt=1 WHERE id=?", jobId);
        UUID eventId = UUID.randomUUID();
        String completion = """
                {"schemaVersion":"1.0","eventId":"%s","eventType":"DocumentIndexCompleted",
                 "documentId":"%s","documentVersion":1,"jobId":"%s","jobAttempt":1,
                 "payload":{"deleted":false}}
                """.formatted(eventId, documentId, jobId);

        controlPlane.indexCompleted(completion);
        controlPlane.indexCompleted(completion);

        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("COMPLETED");
        assertThat(db.queryForObject("""
                select count(*) from control_event_receipts
                where consumer_group='platform-control-plane-v1' and event_id=?
                """, Integer.class, eventId)).isEqualTo(1);
        assertThat(db.queryForObject("select status from documents where id=?", String.class, documentId))
                .isEqualTo("COMPLETED");
    }

    @Test
    void concurrentClaimsForOneJobCreateOnlyOneLiveLease() throws Exception {
        JsonNode accepted = create("control-concurrent-claim", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        db.update("UPDATE ingestion_jobs SET state='QUEUED' WHERE id=?", jobId);
        CountDownLatch start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> tryClaim(jobId, start));
            var second = executor.submit(() -> tryClaim(jobId, start));
            start.countDown();
            int claimed = (first.get(10, TimeUnit.SECONDS) ? 1 : 0)
                    + (second.get(10, TimeUnit.SECONDS) ? 1 : 0);

            assertThat(claimed).isEqualTo(1);
            assertThat(db.queryForObject("select attempt from ingestion_jobs where id=?", Integer.class, jobId))
                    .isEqualTo(1);
            assertThat(db.queryForObject("select lease_token from ingestion_jobs where id=?", UUID.class, jobId))
                    .isNotNull();
        }
    }

    private boolean tryClaim(UUID jobId, CountDownLatch start) throws Exception {
        start.await();
        return transaction.execute(status -> {
            Map<String, Object> job = db.queryForMap(
                    "select state, attempt from ingestion_jobs where id=? for update", jobId);
            if (!List.of("PENDING_OUTBOX", "QUEUED").contains(job.get("state"))) return false;
            return db.update("""
                    update ingestion_jobs set state='PROCESSING', attempt=attempt+1,
                           lease_owner=?, lease_token=?, lease_expires_at=now()+interval '30 seconds'
                    where id=? and state=?
                    """, "claim-test", UUID.randomUUID(), jobId, job.get("state")) == 1;
        });
    }

    @Test
    void opensearchUnavailableMarksReconciliationRunFailed() throws Exception {
        create("control-reconcile-outage", DOCUMENT);
        when(reconciler.versions(anyList())).thenThrow(new IllegalStateException("dependency offline"));

        assertThatThrownBy(() -> controlPlane.reconcile(20, "integration-admin", reconciler))
                .isInstanceOf(com.retrieval.platform.ingestion.ApiException.class)
                .hasMessageContaining("OpenSearch reconciliation dependency failed");
        assertThat(db.queryForObject("""
                select count(*) from reconciliation_runs
                where requested_by='integration-admin' and state='FAILED'
                  and error_code='OPENSEARCH_UNAVAILABLE'
                """, Integer.class)).isEqualTo(1);
    }

    @Test
    void indexingDeadLetterHeadersArePersistedForOperatorInspection() throws Exception {
        JsonNode accepted = create("control-index-dlt", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        db.update("UPDATE ingestion_jobs SET state='INDEXING', attempt=1 WHERE id=?", jobId);
        UUID eventId = UUID.randomUUID();
        String payload = """
                {"schemaVersion":"1.0","eventId":"%s","eventType":"DocumentProcessingCompleted",
                 "documentId":"%s","documentVersion":1,"jobId":"%s","jobAttempt":1}
                """.formatted(eventId, documentId, jobId);
        var record = new ConsumerRecord<>("document.index.dlq.v1", 0, 0,
                documentId.toString(), payload);
        record.headers().add("control-failure-code", "INDEXING_FAILED".getBytes(StandardCharsets.UTF_8));
        record.headers().add("control-failure-stage", "INDEX".getBytes(StandardCharsets.UTF_8));
        record.headers().add("control-failure-message", "Indexing retries exhausted".getBytes(StandardCharsets.UTF_8));
        record.headers().add("control-failure-attempt", "3".getBytes(StandardCharsets.UTF_8));

        controlPlane.indexingDeadLetter(record);

        assertThat(db.queryForObject("select failure_code from dead_letter_events where event_id=?",
                String.class, eventId)).isEqualTo("INDEXING_FAILED");
        assertThat(db.queryForObject("select attempt from dead_letter_events where event_id=?",
                Integer.class, eventId)).isEqualTo(3);
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("FAILED");
    }

    @Test
    void expiredLeasesTransitionToRetryAndThenFailAtAttemptLimit() throws Exception {
        JsonNode accepted = create("control-expired", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        db.update("""
                UPDATE ingestion_jobs SET state='PROCESSING', attempt=1, lease_owner='dead-worker',
                       lease_token=?, lease_expires_at=now()-interval '1 second' WHERE id=?
                """, UUID.randomUUID(), jobId);
        controlPlane.recoverExpiredLeases();
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("RETRY_WAIT");
        assertThat(db.queryForObject("select lease_token from ingestion_jobs where id=?", UUID.class, jobId))
                .isNull();
        assertThat(db.queryForObject("select count(*) from job_history where job_id=? and to_state='RETRY_WAIT'",
                Long.class, jobId)).isEqualTo(1);

        db.update("""
                UPDATE ingestion_jobs SET state='INDEXING', attempt=max_attempts, lease_expires_at=now()-interval '1 second'
                WHERE id=?
                """, jobId);
        controlPlane.recoverExpiredLeases();
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("FAILED");
        assertThat(db.queryForObject("select count(*) from outbox_events where job_id=?", Long.class, jobId))
                .isEqualTo(1);
        assertThat(db.queryForObject("select status from documents where id=?",
                String.class, UUID.fromString(accepted.path("documentId").asText()))).isEqualTo("FAILED");
    }

    @Test
    void expiredIndexingDeadlineQueuesNewIngestionEventForSameJob() throws Exception {
        JsonNode accepted = create("index-timeout-retry", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        UUID originalEventId = db.queryForObject("select id from outbox_events where job_id=?", UUID.class, jobId);
        db.update("""
                UPDATE ingestion_jobs SET state='PROCESSING', attempt=1, lease_owner='worker',
                       lease_token=?, lease_expires_at=now()+interval '1 minute' WHERE id=?
                """, UUID.randomUUID(), jobId);
        controlPlane.processingCompleted("""
                {"eventId":"%s","documentId":"%s","documentVersion":1,"jobId":"%s","jobAttempt":1}
                """.formatted(UUID.randomUUID(), documentId, jobId));
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("INDEXING");
        assertThat(db.queryForObject("select lease_expires_at from ingestion_jobs where id=?",
                java.sql.Timestamp.class, jobId)).isNotNull();

        db.update("UPDATE ingestion_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=?", jobId);
        controlPlane.recoverExpiredLeases();
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("RETRY_WAIT");
        assertThat(db.queryForObject("select count(*) from outbox_events where job_id=?", Long.class, jobId))
                .isEqualTo(2);
        Map<String, Object> retry = db.queryForMap("""
                SELECT id, payload->>'eventId' AS event_id, payload->>'jobId' AS job_id,
                       payload->>'documentVersion' AS version, published_at
                FROM outbox_events WHERE job_id=? AND id<>?
                """, jobId, originalEventId);
        assertThat(retry.get("id").toString()).isEqualTo(retry.get("event_id"));
        assertThat(retry.get("job_id")).isEqualTo(jobId.toString());
        assertThat(retry.get("version")).isEqualTo("1");
        assertThat(retry.get("published_at")).isNull();
        controlPlane.recoverExpiredLeases();
        assertThat(db.queryForObject("select count(*) from outbox_events where job_id=?", Long.class, jobId))
                .isEqualTo(2);
    }

    @Test
    void legacyIndexingJobWithoutDeadlineIsRetried() throws Exception {
        JsonNode accepted = create("legacy-index-timeout", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        db.update("""
                UPDATE ingestion_jobs SET state='INDEXING', attempt=1, lease_expires_at=NULL,
                       updated_at=now()-interval '1 hour' WHERE id=?
                """, jobId);
        controlPlane.recoverExpiredLeases();
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("RETRY_WAIT");
        assertThat(db.queryForObject("select count(*) from outbox_events where job_id=?", Long.class, jobId))
                .isEqualTo(2);
    }

    @Test
    void missingOutboxForIndexingRetryRollsBack() throws Exception {
        JsonNode accepted = create("missing-index-retry-source", DOCUMENT);
        UUID jobId = UUID.fromString(accepted.path("jobId").asText());
        db.update("""
                UPDATE ingestion_jobs SET state='INDEXING', attempt=1, lease_expires_at=NULL,
                       updated_at=now()-interval '1 hour' WHERE id=?
                """, jobId);
        db.update("DELETE FROM outbox_events WHERE job_id=?", jobId);
        assertThatThrownBy(() -> controlPlane.recoverExpiredLeases())
                .isInstanceOf(IllegalStateException.class);
        assertThat(db.queryForObject("select state from ingestion_jobs where id=?", String.class, jobId))
                .isEqualTo("INDEXING");
    }

    @Test
    void reindexAndReconciliationQueueCurrentVersionIntoConfiguredIndex() throws Exception {
        JsonNode accepted = create("control-reindex", DOCUMENT);
        UUID documentId = UUID.fromString(accepted.path("documentId").asText());
        Map<String, Object> reindex = controlPlane.reindex(documentId, 20, "integration-admin");
        assertThat(reindex.get("queued")).isEqualTo(1);
        UUID reindexJob = db.queryForObject(
                "select id from ingestion_jobs where document_id=? order by created_at desc limit 1", UUID.class, documentId);
        assertThat(db.queryForObject(
                "select payload->'payload'->>'operation' from outbox_events where job_id=?",
                String.class, reindexJob)).isEqualTo("REINDEX");

        when(reconciler.versions(anyList())).thenReturn(Map.of());
        Map<String, Object> result = controlPlane.reconcile(20, "integration-admin", reconciler);
        assertThat(result.get("requeued")).isEqualTo(1);
        UUID runId = (UUID) result.get("runId");
        assertThat(controlPlane.reconciliation(runId).get("state")).isEqualTo("COMPLETED");
        verify(reconciler).versions(List.of(documentId));
    }

    @Test
    void controlPlaneEndpointsRequireAdminScopeAndReportStatistics() throws Exception {
        mvc.perform(get("/api/v1/control/stats").with(read()))
                .andExpect(status().isForbidden());
        mvc.perform(post("/api/v1/control/pipeline/pause").with(controlAdmin())
                        .contentType(MediaType.APPLICATION_JSON).content("{\"reason\":\"maintenance\"}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.paused").value(true));
        mvc.perform(get("/api/v1/control/stats").with(controlAdmin()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.pipelinePaused").value(true));
        mvc.perform(post("/api/v1/control/pipeline/resume").with(controlAdmin())
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.paused").value(false));
    }

    private JsonNode create(String key, String body) throws Exception {
        String response = mvc.perform(post("/api/v1/documents").with(write()).header("Idempotency-Key", key)
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
        return json.readTree(response);
    }

    private long count(String table) {
        return db.queryForObject("select count(*) from " + table, Long.class);
    }

    private String objectBytes(String key) {
        return s3.getObjectAsBytes(GetObjectRequest.builder().bucket(BUCKET).key(key).build()).asUtf8String();
    }

    private static RequestPostProcessor write() {
        return jwt().authorities(new SimpleGrantedAuthority("SCOPE_documents.write"));
    }

    private static RequestPostProcessor read() {
        return jwt().authorities(new SimpleGrantedAuthority("SCOPE_documents.read"));
    }

    private static RequestPostProcessor controlAdmin() {
        return jwt().authorities(new SimpleGrantedAuthority("SCOPE_control.admin"));
    }
}
