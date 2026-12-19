package com.retrieval.search;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("search")
public record SearchProperties(String opensearchUrl, String readAlias, String username, String password,
        String issuer, String audience, double titleBoost, double contentBoost,
        Duration connectTimeout, Duration requestTimeout) {
    public SearchProperties {
        URI uri;
        try { uri = URI.create(opensearchUrl); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid OpenSearch URL"); }
        String host = uri.getHost();
        boolean loopback = host != null && (host.equalsIgnoreCase("localhost") || host.equals("127.0.0.1")
                || host.equals("::1") || host.equals("[::1]"));
        if (host == null || uri.getScheme() == null || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || (uri.getPath() != null && !uri.getPath().isEmpty() && !uri.getPath().equals("/"))
                || !(uri.getScheme().equalsIgnoreCase("https") || (uri.getScheme().equalsIgnoreCase("http") && loopback)))
            throw new IllegalArgumentException("OpenSearch requires HTTPS except on loopback");
        boolean user = username != null && !username.isBlank();
        boolean pass = password != null && !password.isBlank();
        if (user != pass || (!loopback && !user) || (user && username.contains(":")))
            throw new IllegalArgumentException("Invalid OpenSearch credentials");
        if (readAlias == null || !readAlias.matches("[a-z0-9][a-z0-9._-]{0,254}"))
            throw new IllegalArgumentException("Invalid read alias");
        if (issuer == null || issuer.isBlank() || audience == null || audience.isBlank())
            throw new IllegalArgumentException("JWT issuer and audience are required");
        URI issuerUri;
        try { issuerUri = URI.create(issuer); }
        catch (IllegalArgumentException e) { throw new IllegalArgumentException("Invalid JWT issuer"); }
        String issuerHost = issuerUri.getHost();
        boolean localIssuer = issuerHost != null && (issuerHost.equalsIgnoreCase("localhost")
                || issuerHost.equals("127.0.0.1") || issuerHost.equals("::1") || issuerHost.equals("[::1]"));
        if (issuerHost == null || issuerUri.getUserInfo() != null || issuerUri.getQuery() != null
                || issuerUri.getFragment() != null || issuerUri.getScheme() == null
                || !(issuerUri.getScheme().equalsIgnoreCase("https")
                || (localIssuer && issuerUri.getScheme().equalsIgnoreCase("http"))))
            throw new IllegalArgumentException("JWT issuer requires HTTPS except on loopback");
        if (!Double.isFinite(titleBoost) || titleBoost <= 0 || !Double.isFinite(contentBoost) || contentBoost <= 0)
            throw new IllegalArgumentException("Search boosts must be positive finite values");
        if (connectTimeout == null || connectTimeout.isZero() || connectTimeout.isNegative()
                || requestTimeout == null || requestTimeout.isZero() || requestTimeout.isNegative())
            throw new IllegalArgumentException("Timeouts must be positive");
    }
}
