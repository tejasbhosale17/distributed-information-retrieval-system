package com.retrieval.search;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
class SearchCache {
    private static final Logger log = LoggerFactory.getLogger(SearchCache.class);
    private final SemanticProperties p;
    private final ObjectMapper mapper;
    private final LettuceConnectionFactory factory;
    private final ReactiveStringRedisTemplate redis;

    SearchCache(SemanticProperties p, ObjectMapper mapper) {
        this.p = p;
        this.mapper = mapper;
        if (p.redisUri() == null || p.redisUri().isBlank() || p.indexGeneration() == null || p.indexGeneration().isBlank()) {
            factory = null;
            redis = null;
        } else {
            final RedisURI uri;
            try { uri = RedisURI.create(p.redisUri()); }
            catch (RuntimeException e) { throw new IllegalArgumentException("Invalid Redis URI"); }
            RedisStandaloneConfiguration standalone =
                    (RedisStandaloneConfiguration) LettuceConnectionFactory.createRedisConfiguration(uri);
            var client = LettuceClientConfiguration.builder()
                    .commandTimeout(p.redisTimeout())
                    .shutdownQuietPeriod(Duration.ZERO)
                    .shutdownTimeout(p.redisTimeout())
                    .clientOptions(ClientOptions.builder().autoReconnect(false)
                            .socketOptions(SocketOptions.builder().connectTimeout(p.redisTimeout()).build()).build());
            if (uri.isSsl()) client.useSsl();
            factory = new LettuceConnectionFactory(standalone, client.build());
            factory.setEagerInitialization(false);
            factory.afterPropertiesSet();
            redis = new ReactiveStringRedisTemplate(factory);
        }
    }

    String key(Object effectiveRequest) {
        if (redis == null) return null;
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(mapper.writeValueAsBytes(effectiveRequest));
            return p.cacheNamespace() + ":" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException | JsonProcessingException e) {
            throw new IllegalStateException("Cannot construct cache key", e);
        }
    }
    SearchResponse get(String key) {
        if (key == null) return null;
        String value = failOpen(redis.opsForValue().get(key)).block();
        if (value == null || value.length() > 2_000_000) return null;
        try {
            SearchResponse response = mapper.readValue(value, SearchResponse.class);
            if (response == null || response.mode() == null || response.tookMs() < 0 || response.total() < 0
                    || response.hits() == null || response.hits().isEmpty() || response.total() < response.hits().size()
                    || response.hits().stream().anyMatch(hit -> hit == null || hit.documentId() == null
                    || hit.documentId().isBlank() || hit.documentVersion() < 1 || !Double.isFinite(hit.score())))
                return null;
            return response;
        }
        catch (JsonProcessingException e) { return null; }
    }
    boolean put(String key, SearchResponse response) {
        if (key == null || response == null || response.hits() == null || response.hits().isEmpty()) return false;
        final String value;
        try { value = mapper.writeValueAsString(response); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Cannot serialize search response", e); }
        if (value.getBytes(StandardCharsets.UTF_8).length > 2_000_000) return false;
        return Boolean.TRUE.equals(failOpen(redis.opsForValue().set(key, value, p.cacheTtl())).block());
    }
    private <T> Mono<T> failOpen(Mono<T> operation) {
        return operation.timeout(p.redisTimeout()).onErrorResume(error -> {
            if (error instanceof DataAccessException || error instanceof RedisException || error instanceof TimeoutException) {
                log.warn("Redis cache unavailable; bypassing cache");
                return Mono.empty();
            }
            return Mono.error(error);
        });
    }
    @PreDestroy void close() { if (factory != null) factory.destroy(); }
}
