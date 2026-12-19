package com.retrieval.search;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("search.semantic")
public record SemanticProperties(String embeddingUrl, String model, String revision, int dimension,
        Duration connectTimeout, Duration requestTimeout, int rrfK, int bm25Candidates, int semanticCandidates,
        String redisUri, Duration redisTimeout, Duration cacheTtl, String cacheNamespace, String indexGeneration) {
    public SemanticProperties {
        URI url;
        try { url = URI.create(embeddingUrl); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid embedding URL"); }
        if (url.getHost() == null || url.getScheme() == null || url.getUserInfo() != null
                || url.getQuery() != null || url.getFragment() != null
                || (url.getPath() != null && !url.getPath().isEmpty() && !url.getPath().equals("/"))
                || !(url.getScheme().equalsIgnoreCase("https")
                || (url.getScheme().equalsIgnoreCase("http") && loopback(url.getHost()))))
            throw new IllegalArgumentException("Embedding URL requires HTTPS except on loopback");
        if (model == null || model.isBlank() || revision == null || revision.isBlank()
                || model.length() > 256 || revision.length() > 256 || dimension < 1 || dimension > 4096)
            throw new IllegalArgumentException("Invalid embedding identity");
        if (!timeout(connectTimeout) || !timeout(requestTimeout) || !timeout(redisTimeout) || !positive(cacheTtl)
                || cacheTtl.toSeconds() < 1 || cacheTtl.compareTo(Duration.ofDays(1)) > 0)
            throw new IllegalArgumentException("Invalid timeout or cache TTL");
        if (rrfK < 1 || rrfK > 10000 || bm25Candidates < 1 || bm25Candidates > 1000
                || semanticCandidates < 1 || semanticCandidates > 1000)
            throw new IllegalArgumentException("Invalid ranking defaults");
        if (cacheNamespace == null || !cacheNamespace.matches("[A-Za-z0-9._-]{1,64}")
                || (indexGeneration != null && !indexGeneration.isBlank()
                && !indexGeneration.matches("[A-Za-z0-9._-]{1,128}")))
            throw new IllegalArgumentException("Invalid cache namespace or index generation");
        if (redisUri != null && !redisUri.isBlank()) {
            URI redis;
            try { redis = URI.create(redisUri); }
            catch (Exception e) { throw new IllegalArgumentException("Invalid Redis URI"); }
            String path = redis.getRawPath();
            if (redis.getHost() == null || redis.getScheme() == null || redis.getRawQuery() != null
                    || redis.getRawFragment() != null || redis.getPort() == 0 || redis.getPort() > 65535
                    || (path != null && !path.isEmpty() && !path.equals("/") && !path.matches("/[0-9]+"))
                    || !(redis.getScheme().equalsIgnoreCase("rediss")
                    || (redis.getScheme().equalsIgnoreCase("redis") && loopback(redis.getHost()))))
                throw new IllegalArgumentException("Invalid Redis URI or TLS required except on loopback");
        }
    }
    static boolean loopback(String host) {
        return host.equalsIgnoreCase("localhost") || host.equals("127.0.0.1")
                || host.equals("::1") || host.equals("[::1]");
    }
    @Override public String toString() { return "SemanticProperties[redisUri=<redacted>]"; }
    private static boolean positive(Duration value) { return value != null && !value.isNegative() && !value.isZero(); }
    private static boolean timeout(Duration value) {
        return value != null && value.compareTo(Duration.ofMillis(1)) >= 0
                && value.compareTo(Duration.ofMinutes(1)) <= 0;
    }
}
