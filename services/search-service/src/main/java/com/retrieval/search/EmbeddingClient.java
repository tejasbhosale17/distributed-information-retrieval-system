package com.retrieval.search;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
class EmbeddingClient {
    private final SemanticProperties p;
    private final ObjectMapper mapper;
    private final HttpClient http;

    EmbeddingClient(SemanticProperties p, ObjectMapper mapper) {
        this.p = p;
        this.mapper = mapper;
        this.http = HttpClient.newBuilder().connectTimeout(p.connectTimeout())
                .followRedirects(HttpClient.Redirect.NEVER).build();
    }
    double[] embed(String text) {
        try {
            String body = mapper.writeValueAsString(mapper.createObjectNode().put("text", text));
            HttpRequest request = HttpRequest.newBuilder(URI.create(p.embeddingUrl().replaceAll("/+$", "")
                            + "/v1/embeddings/query")).timeout(p.requestTimeout())
                    .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();
            CompletableFuture<HttpResponse<byte[]>> pending = http.sendAsync(request, info -> new LimitedBody());
            try {
                HttpResponse<byte[]> response = pending.get(p.requestTimeout().toMillis(), TimeUnit.MILLISECONDS);
                if (response.statusCode() < 200 || response.statusCode() >= 300) throw unavailable();
                JsonNode root = mapper.readTree(response.body());
                if (root == null || !p.model().equals(root.path("model").asText())
                        || !p.revision().equals(root.path("revision").asText())
                        || !root.path("dimension").isIntegralNumber() || !root.path("dimension").canConvertToInt()
                        || root.path("dimension").asInt() != p.dimension()
                        || !root.path("normalized").isBoolean() || !root.path("normalized").asBoolean()
                        || !root.path("embedding").isArray() || root.path("embedding").size() != p.dimension())
                    throw unavailable();
                double[] vector = new double[p.dimension()];
                double norm = 0;
                for (int i = 0; i < vector.length; i++) {
                    JsonNode value = root.path("embedding").get(i);
                    if (!value.isNumber() || !Double.isFinite(value.asDouble())) throw unavailable();
                    vector[i] = value.asDouble();
                    norm += vector[i] * vector[i];
                }
                if (!Double.isFinite(norm) || Math.abs(norm - 1.0) > 0.001) throw unavailable();
                return vector;
            } catch (TimeoutException e) {
                pending.cancel(true);
                throw unavailable();
            } catch (InterruptedException e) {
                pending.cancel(true);
                throw e;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable();
        } catch (IOException | ExecutionException e) {
            throw unavailable();
        }
    }
    private static class LimitedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final HttpResponse.BodySubscriber<byte[]> delegate = HttpResponse.BodySubscribers.ofByteArray();
        private Flow.Subscription subscription;
        private long bytes;
        public CompletionStage<byte[]> getBody() { return delegate.getBody(); }
        public void onSubscribe(Flow.Subscription value) { subscription = value; delegate.onSubscribe(value); }
        public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) bytes += buffer.remaining();
            if (bytes > 262144) {
                subscription.cancel();
                delegate.onError(new IOException("Response too large"));
            } else delegate.onNext(buffers);
        }
        public void onError(Throwable error) { delegate.onError(error); }
        public void onComplete() { delegate.onComplete(); }
    }
    private static DependencyException unavailable() {
        return new DependencyException(HttpStatus.SERVICE_UNAVAILABLE, "EMBEDDING_UNAVAILABLE", "Embedding dependency unavailable");
    }
}
