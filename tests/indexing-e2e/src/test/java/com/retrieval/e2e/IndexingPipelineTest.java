package com.retrieval.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.retrieval.indexing.IndexingApplication;
import com.retrieval.platform.PlatformApplication;
import com.retrieval.search.SearchApplication;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

@Testcontainers
class IndexingPipelineTest {
    private static final String USER = "integration-user";
    private static final String PASSWORD = "integration-password";
    private static final String REDIS_PASSWORD = "integration-redis-password";
    private static final String BUCKET = "integration-documents";
    private static final String INPUT = "document.ingestion.requested.v1";
    private static final String OUTPUT = "document.processing.completed.v1";
    private static final String GROUP = "indexing-e2e";
    private static final String READ_ALIAS = "e2e-read";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @Container static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(
            DockerImageName.parse("postgres:16.6-alpine"));
    @Container static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.8.0"));
    @Container static final GenericContainer<?> MINIO = new GenericContainer<>(DockerImageName.parse(
            System.getenv().getOrDefault("TEST_MINIO_IMAGE", "minio/minio:RELEASE.2025-02-07T23-21-09Z")))
            .withEnv("MINIO_ROOT_USER", USER).withEnv("MINIO_ROOT_PASSWORD", PASSWORD)
            .withCommand("server", "/data").withExposedPorts(9000)
            .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));
    @Container static final GenericContainer<?> SEARCH = new GenericContainer<>(
            DockerImageName.parse("opensearchproject/opensearch:2.19.1"))
            .withEnv("discovery.type", "single-node")
            .withEnv("DISABLE_SECURITY_PLUGIN", "true")
            .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
            .withExposedPorts(9200).waitingFor(Wait.forHttp("/_cluster/health").forPort(9200))
            .withStartupTimeout(Duration.ofMinutes(3));
    @Container static final GenericContainer<?> REDIS = new GenericContainer<>(
            DockerImageName.parse("redis:7.4.1-alpine"))
            .withCommand("redis-server", "--requirepass", REDIS_PASSWORD)
            .withExposedPorts(6379);

    @Test
    void ingestionProcessingIndexingUpdateStaleReplayAndDelete() throws Exception {
        provision();
        Process worker = null;
        try (ConfigurableApplicationContext platform = startPlatform();
             ConfigurableApplicationContext indexer = startIndexer();
             ConfigurableApplicationContext search = startSearch();
             KafkaConsumer<String, String> events = consumer();
             KafkaProducer<String, String> producer = producer()) {
            worker = startWorker();
            int port = ((WebServerApplicationContext) platform).getWebServer().getPort();
            String api = "http://localhost:" + port + "/api/v1/documents";
            String searchApi = "http://localhost:"
                    + ((WebServerApplicationContext) search).getWebServer().getPort()
                    + "/api/v1/search";
            HttpResponse<String> unauthenticated = request("POST", api, "{}");
            assertThat(unauthenticated.statusCode()).isEqualTo(401);
            HttpResponse<String> unauthenticatedSearch = request("POST", searchApi + "/keyword",
                    "{\"query\":\"firstversionmarker\"}");
            assertThat(unauthenticatedSearch.statusCode()).isEqualTo(401);
            String original = "firstversionmarker " + "alpha beta gamma delta epsilon zeta eta theta ".repeat(8);
            JsonNode created = mutate("POST", api, null, document(original));
            String id = created.path("documentId").asText();
            String jobId = created.path("jobId").asText();
            assertThat(UUID.fromString(id)).isNotNull();
            assertThat(UUID.fromString(jobId)).isNotNull();
            JsonNode first = awaitDocument(id, 1, worker);
            awaitJobCompleted(api, jobId);
            assertThat(first.path("chunks").size()).isGreaterThan(1);
            assertSearch(searchApi, id, "firstversionmarker", true);
            assertExplanation(searchApi, id, "firstversionmarker");
            assertRetrievalMode(searchApi, id, "firstversionmarker", "SEMANTIC");
            String cacheState = assertRetrievalMode(searchApi, id, "firstversionmarker", "HYBRID");
            assertThat(cacheState).isIn("MISS", "BYPASS");
            assertThat(assertRetrievalMode(searchApi, id, "firstversionmarker", "HYBRID")).isEqualTo("HIT");
            ConsumerRecord<String, String> firstEvent = awaitEvent(events, id, 1, worker);

            mutate("PUT", api + "/" + id, "1", document("secondversionmarker short document"));
            JsonNode updated = awaitDocument(id, 2, worker);
            assertThat(updated.path("chunks").size()).isEqualTo(1);
            awaitCacheExpiry();
            assertSearch(searchApi, id, "secondversionmarker", true);
            assertSearch(searchApi, id, "firstversionmarker", false);

            replayAndAwaitCommit(producer, firstEvent);
            assertThat(readDocument(id).path("documentVersion").asInt()).isEqualTo(2);
            assertSearch(searchApi, id, "firstversionmarker", false);

            mutate("DELETE", api + "/" + id, "2", null);
            awaitDeleted(id, 3, worker);
            awaitCacheExpiry();
            replayAndAwaitCommit(producer, firstEvent);
            assertThat(readDocument(id).path("documentVersion").asInt()).isEqualTo(3);
            assertSearch(searchApi, id, "secondversionmarker", false);
            assertNoDeadLetters();
        } finally {
            if (worker != null) {
                worker.destroy();
                if (!worker.waitFor(10, TimeUnit.SECONDS)) {
                    worker.destroyForcibly();
                    worker.waitFor(10, TimeUnit.SECONDS);
                }
            }
        }
    }

    private static void provision() throws Exception {
        try (S3Client s3 = S3Client.builder().endpointOverride(URI.create(minioUrl())).region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(USER, PASSWORD)))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build()).build()) {
            s3.createBucket(b -> b.bucket(BUCKET));
        }
        try (AdminClient admin = admin()) {
            admin.createTopics(List.of(INPUT, OUTPUT, "document.index.completed.v1",
                            "document.processing.dlq.v1", "document.index.dlq.v1")
                    .stream().map(t -> new NewTopic(t, 1, (short) 1)).toList()).all().get(30, TimeUnit.SECONDS);
        }
    }

    private static ConfigurableApplicationContext startPlatform() {
        return start(new Class<?>[]{PlatformApplication.class, TestJwt.class}, WebApplicationType.SERVLET,
                "--server.port=0",
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=" + POSTGRES.getUsername(),
                "--spring.datasource.password=" + POSTGRES.getPassword(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.kafka.producer.key-serializer=" + StringSerializer.class.getName(),
                "--spring.kafka.producer.value-serializer=" + StringSerializer.class.getName(),
                "--ingestion.storage.endpoint=" + minioUrl(),
                "--ingestion.storage.bucket=" + BUCKET,
                "--ingestion.storage.access-key=" + USER,
                "--ingestion.storage.secret-key=" + PASSWORD,
                "--ingestion.outbox.topic=" + INPUT,
                "--ingestion.outbox.poll-ms=250");
    }

    private static ConfigurableApplicationContext startIndexer() {
        return start(new Class<?>[]{IndexingApplication.class}, WebApplicationType.NONE,
                "--spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration",
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.kafka.consumer.group-id=" + GROUP,
                "--spring.kafka.consumer.auto-offset-reset=earliest",
                "--spring.kafka.consumer.enable-auto-commit=false",
                "--spring.kafka.consumer.key-deserializer=" + StringDeserializer.class.getName(),
                "--spring.kafka.consumer.value-deserializer=" + StringDeserializer.class.getName(),
                "--spring.kafka.producer.key-serializer=" + StringSerializer.class.getName(),
                "--spring.kafka.producer.value-serializer=" + StringSerializer.class.getName(),
                "--indexer.topic=" + OUTPUT,
                "--indexer.dead-letter-topic=document.index.dlq.v1",
                "--indexer.retry-interval-ms=500",
                "--indexer.retry-attempts=3",
                "--indexer.opensearch-url=" + searchUrl(),
                "--indexer.index=e2e-index",
                "--indexer.read-alias=" + READ_ALIAS,
                "--indexer.write-alias=e2e-write",
                "--indexer.s3-endpoint=" + minioUrl(),
                "--indexer.s3-region=us-east-1",
                "--indexer.s3-bucket=" + BUCKET,
                "--indexer.s3-access-key=" + USER,
                "--indexer.s3-secret-key=" + PASSWORD,
                "--indexer.max-artifact-bytes=10485760",
                "--indexer.max-chunks=10000",
                "--indexer.max-content-chars=10000000",
                "--indexer.embedding-dimension=384");
    }

    private static ConfigurableApplicationContext startSearch() {
        return start(new Class<?>[]{SearchApplication.class, TestJwt.class}, WebApplicationType.SERVLET,
                "--server.port=0",
                "--spring.main.allow-bean-definition-overriding=true",
                "--spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration",
                "--search.opensearch-url=" + searchUrl(),
                "--search.read-alias=" + READ_ALIAS,
                "--search.username=",
                "--search.password=",
                "--search.issuer=https://issuer.example",
                "--search.audience=search",
                "--search.title-boost=3.0",
                "--search.content-boost=1.0",
                "--search.semantic.embedding-url=http://127.0.0.1:18081",
                "--search.semantic.model=sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
                "--search.semantic.revision=e8f8c211226b894fcb81acc59f3b34ba3efd5f42",
                "--search.semantic.dimension=384",
                "--search.semantic.connect-timeout=3s",
                "--search.semantic.request-timeout=10s",
                "--search.semantic.rrf-k=60",
                "--search.semantic.bm25-candidates=100",
                "--search.semantic.semantic-candidates=100",
                "--search.semantic.redis-uri=redis://:" + REDIS_PASSWORD + "@"
                        + REDIS.getHost() + ":" + REDIS.getMappedPort(6379) + "/0",
                "--search.semantic.index-generation=e2e-vector-v2",
                "--search.semantic.redis-timeout=500ms",
                "--search.semantic.cache-ttl=1s",
                "--search.semantic.cache-namespace=e2e-search",
                "--search.connect-timeout=3s",
                "--search.request-timeout=10s");
    }

    private static ConfigurableApplicationContext start(Class<?>[] sources, WebApplicationType type, String... args) {
        SpringApplication app = new SpringApplication(sources);
        app.setWebApplicationType(type);
        List<String> options = new ArrayList<>();
        // Both applications have an application.yml; avoid classpath resource ambiguity.
        options.add("--spring.config.location=optional:file:./nonexistent-e2e-config.yml");
        options.addAll(List.of(args));
        return app.run(options.toArray(String[]::new));
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class TestJwt {
        @Bean JwtDecoder jwtDecoder() {
            return token -> {
                if (!"e2e-token".equals(token)) throw new JwtException("Invalid test token");
                return Jwt.withTokenValue(token).header("alg", "none").subject("integration-test")
                        .claim("scope", "documents.read documents.write search.read control.admin")
                        .issuedAt(Instant.now()).expiresAt(Instant.now().plusSeconds(300)).build();
            };
        }
    }

    private static Process startWorker() throws Exception {
        Path root = Path.of("").toAbsolutePath();
        while (root != null && !Files.isDirectory(root.resolve("workers").resolve("document-processing"))) {
            root = root.getParent();
        }
        if (root == null) throw new IllegalStateException("Cannot locate worker directory");
        Path dir = root.resolve("workers").resolve("document-processing");
        String executable = System.getenv("PYTHON_EXECUTABLE");
        if (executable == null || executable.isBlank()) {
            Path venv = dir.resolve(".venv").resolve(System.getProperty("os.name").startsWith("Windows")
                    ? "Scripts\\python.exe" : "bin/python");
            if (!Files.isRegularFile(venv)) throw new IllegalStateException(
                    "Set PYTHON_EXECUTABLE or create workers/document-processing/.venv with worker dependencies");
            executable = venv.toString();
        }
        ProcessBuilder builder = new ProcessBuilder(executable, "-m", "document_worker")
                .directory(dir.toFile()).redirectErrorStream(true)
                .redirectOutput(root.resolve("tests").resolve("indexing-e2e").resolve("target")
                        .resolve("worker-e2e.log").toFile());
        Map<String, String> env = builder.environment();
        env.put("PYTHONPATH", dir.resolve("src").toString());
        env.put("PYTHONUNBUFFERED", "1");
        env.put("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers().replaceFirst("^PLAINTEXT://", ""));
        env.put("KAFKA_INPUT_TOPIC", INPUT);
        env.put("KAFKA_OUTPUT_TOPIC", OUTPUT);
        env.put("KAFKA_DLT_TOPIC", "document.processing.dlq.v1");
        env.put("KAFKA_GROUP_ID", "document-worker-e2e");
        env.put("DATABASE_HOST", POSTGRES.getHost());
        env.put("DATABASE_PORT", POSTGRES.getMappedPort(5432).toString());
        env.put("DATABASE_NAME", POSTGRES.getDatabaseName());
        env.put("DATABASE_USER", POSTGRES.getUsername());
        env.put("DATABASE_PASSWORD", POSTGRES.getPassword());
        env.put("S3_ENDPOINT", minioUrl());
        env.put("DOCUMENTS_BUCKET", BUCKET);
        env.put("S3_REGION", "us-east-1");
        env.put("S3_ACCESS_KEY", USER);
        env.put("S3_SECRET_KEY", PASSWORD);
        env.put("EMBEDDING_SERVICE_URL", "http://127.0.0.1:18081");
        env.put("EMBEDDING_DIMENSION", "384");
        env.put("WORKER_CHUNK_TOKENS", "8");
        env.put("WORKER_CHUNK_OVERLAP_TOKENS", "2");
        return builder.start();
    }

    private static String document(String text) throws Exception {
        return JSON.writeValueAsString(Map.of("title", "E2E", "source", "test", "mimeType", "text/plain",
                "content", text, "metadata", Map.of("suite", "indexing-e2e")));
    }

    private static JsonNode mutate(String method, String url, String version, String body) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer e2e-token").header("Idempotency-Key", UUID.randomUUID().toString());
        if (version != null) request.header("If-Match", "\"" + version + "\"");
        if (body != null) request.header("Content-Type", "application/json");
        HttpResponse<String> response = HTTP.send(request.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("%s %s: %s", method, url, response.body()).isEqualTo(202);
        return JSON.readTree(response.body());
    }

    private static JsonNode awaitDocument(String id, int version, Process worker) throws Exception {
        long end = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        JsonNode last = null;
        while (System.nanoTime() < end) {
            checkWorker(worker);
            last = readDocument(id);
            if (last.path("documentVersion").asInt() == version && !last.path("deleted").asBoolean()) return last;
            Thread.sleep(500);
        }
        throw new AssertionError("Timed out waiting for version " + version + "; last document: " + last);
    }

    private static void awaitJobCompleted(String api, String jobId) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        JsonNode last = null;
        while (System.nanoTime() < end) {
            String controlApi = api.substring(0, api.lastIndexOf("/documents")) + "/control/jobs/" + jobId;
            HttpResponse<String> response = request("GET", controlApi, null, true);
            if (response.statusCode() == 200) {
                last = JSON.readTree(response.body());
                if ("COMPLETED".equals(last.path("state").asText())) return;
                if ("FAILED".equals(last.path("state").asText())) {
                    throw new AssertionError("Ingestion job failed: " + last);
                }
            }
            Thread.sleep(250);
        }
        throw new AssertionError("Timed out waiting for indexed completion event; last job: " + last);
    }

    private static void awaitDeleted(String id, int version, Process worker) throws Exception {
        long end = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        while (System.nanoTime() < end) {
            checkWorker(worker);
            JsonNode last = readDocument(id);
            if (last.path("documentVersion").asInt() == version && last.path("deleted").asBoolean()) return;
            Thread.sleep(500);
        }
        throw new AssertionError("Timed out waiting for delete tombstone version " + version);
    }

    private static void checkWorker(Process worker) {
        if (!worker.isAlive()) throw new AssertionError("Python worker exited with code " + worker.exitValue()
                + "; see tests/indexing-e2e/target/worker-e2e.log");
    }

    private static JsonNode readDocument(String id) throws Exception {
        HttpResponse<String> response = request("GET", searchUrl() + "/e2e-index/_doc/" + id, null);
        if (response.statusCode() == 404) return JSON.createObjectNode();
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return JSON.readTree(response.body()).path("_source");
    }

    private static void assertSearch(String searchApi, String id, String token, boolean expected) throws Exception {
        HttpResponse<String> refresh = request("POST", searchUrl() + "/e2e-index/_refresh", "");
        assertThat(refresh.statusCode()).as(refresh.body()).isEqualTo(200);
        String query = JSON.writeValueAsString(Map.of(
                "query", token,
                "size", 10,
                "filters", Map.of("source", List.of("test")),
                "highlight", true));
        HttpResponse<String> response = request("POST", searchApi + "/keyword", query, true);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        JsonNode body = JSON.readTree(response.body());
        assertThat(body.path("mode").asText()).isEqualTo("KEYWORD");
        assertThat(body.path("cache").asText()).isIn("MISS", "BYPASS");
        JsonNode hits = body.path("hits");
        boolean found = false;
        for (JsonNode hit : hits) {
            if (id.equals(hit.path("documentId").asText())) {
                found = true;
                assertThat(hit.path("documentVersion").asInt()).isGreaterThan(0);
                assertThat(hit.path("score").asDouble()).isPositive();
                if (expected) {
                    assertThat(hit.path("snippet").asText()).contains("<em>");
                    assertThat(hit.path("source").asText()).isEqualTo("test");
                }
            }
        }
        assertThat(found).as("search for %s: %s", token, response.body()).isEqualTo(expected);
    }

    private static void assertExplanation(String searchApi, String id, String query) throws Exception {
        String request = JSON.writeValueAsString(Map.of("query", query, "size", 10,
                "filters", Map.of("documentId", List.of(id))));
        HttpResponse<String> response = request("POST", searchApi + "/explain", request, true);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        JsonNode hit = JSON.readTree(response.body()).path("hits").get(0);
        assertThat(hit.path("documentId").asText()).isEqualTo(id);
        assertThat(hit.path("matchedQueries").get(0).asText()).isEqualTo("keyword_full_text");
        assertThat(hit.path("explanation").path("value").asDouble()).isPositive();
    }

    private static String assertRetrievalMode(String searchApi, String id, String query, String mode)
            throws Exception {
        String body = JSON.writeValueAsString(Map.of(
                "mode", mode,
                "query", query,
                "size", 10,
                "filters", Map.of("source", List.of("test")),
                "ranking", Map.of("rrfK", 60, "bm25Candidates", 10, "semanticCandidates", 10)));
        HttpResponse<String> response = request("POST", searchApi, body, true);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        JsonNode result = JSON.readTree(response.body());
        assertThat(result.path("mode").asText()).isEqualTo(mode);
        JsonNode hits = result.path("hits");
        assertThat(hits.isArray()).isTrue();
        assertThat(hits.size()).isPositive();
        assertThat(hits.get(0).path("documentId").asText()).isEqualTo(id);
        assertThat(hits.get(0).path("score").asDouble()).isPositive();
        return result.path("cache").asText();
    }

    private static void awaitCacheExpiry() throws InterruptedException {
        Thread.sleep(1200);
    }

    private static HttpResponse<String> request(String method, String url, String body) throws Exception {
        return request(method, url, body, false);
    }

    private static HttpResponse<String> request(String method, String url, String body, boolean authenticated)
            throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15));
        if (body != null) builder.header("Content-Type", "application/json");
        if (authenticated) builder.header("Authorization", "Bearer e2e-token");
        return HTTP.send(builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static KafkaConsumer<String, String> consumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-observer-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(OUTPUT));
        return consumer;
    }

    private static KafkaProducer<String, String> producer() {
        return new KafkaProducer<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()));
    }

    private static ConsumerRecord<String, String> awaitEvent(KafkaConsumer<String, String> consumer,
                                                               String id, int version, Process worker) throws Exception {
        long end = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        while (System.nanoTime() < end) {
            checkWorker(worker);
            for (ConsumerRecord<String, String> event : consumer.poll(Duration.ofMillis(500))) {
                JsonNode node = JSON.readTree(event.value());
                if (id.equals(event.key()) && node.path("documentVersion").asInt() == version) return event;
            }
        }
        throw new AssertionError("Timed out waiting for processing-completed event version " + version);
    }

    private static void replayAndAwaitCommit(KafkaProducer<String, String> producer,
                                              ConsumerRecord<String, String> old) throws Exception {
        var sent = producer.send(new ProducerRecord<>(OUTPUT, old.key(), old.value())).get(30, TimeUnit.SECONDS);
        TopicPartition partition = new TopicPartition(OUTPUT, sent.partition());
        long end = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        try (AdminClient admin = admin()) {
            while (System.nanoTime() < end) {
                var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS);
                if (offsets.containsKey(partition) && offsets.get(partition).offset() > sent.offset()) return;
                Thread.sleep(500);
            }
        }
        throw new AssertionError("Indexer did not commit replay at offset " + sent.offset());
    }

    private static AdminClient admin() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    private static void assertNoDeadLetters() throws Exception {
        try (AdminClient admin = admin()) {
            for (String topic : List.of("document.processing.dlq.v1", "document.index.dlq.v1")) {
                TopicPartition partition = new TopicPartition(topic, 0);
                long end = admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all()
                        .get(10, TimeUnit.SECONDS).get(partition).offset();
                assertThat(end).as("unexpected dead-letter events on %s", topic).isZero();
            }
        }
    }

    private static String minioUrl() { return "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000); }
    private static String searchUrl() { return "http://" + SEARCH.getHost() + ":" + SEARCH.getMappedPort(9200); }
}
