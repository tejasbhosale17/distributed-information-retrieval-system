package com.retrieval.platform.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtException;

class JwtValidationTest {
    @Test
    void requiresExpirationAndValidatesIssuerAudienceAndSignature() throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        var pair = generator.generateKeyPair();
        RSAKey key = new RSAKey.Builder((RSAPublicKey) pair.getPublic())
                .privateKey((RSAPrivateKey) pair.getPrivate()).keyID("test").build();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String issuer = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/", exchange -> {
            String body = exchange.getRequestURI().getPath().contains("jwks")
                    ? new JWKSet(key.toPublicJWK()).toString()
                    : "{\"issuer\":\"" + issuer + "\",\"jwks_uri\":\"" + issuer + "/jwks\"}";
            byte[] data = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, data.length);
            exchange.getResponseBody().write(data);
            exchange.close();
        });
        server.start();
        try {
            JwtDecoder decoder = new InfrastructureConfiguration().jwtDecoder(issuer, List.of("platform"));
            assertThat(decoder.decode(token(key, issuer, "platform", Instant.now().plusSeconds(120)))
                    .getSubject()).isEqualTo("user");
            assertThatThrownBy(() -> decoder.decode(token(key, issuer, "platform", null)))
                    .isInstanceOf(JwtException.class);
            assertThatThrownBy(() -> decoder.decode(token(key, issuer, "platform", Instant.now().minusSeconds(120))))
                    .isInstanceOf(JwtException.class);
            assertThatThrownBy(() -> decoder.decode(token(key, issuer, "other", Instant.now().plusSeconds(120))))
                    .isInstanceOf(JwtException.class);
            assertThatThrownBy(() -> decoder.decode(token(key, issuer, null, Instant.now().plusSeconds(120))))
                    .isInstanceOf(JwtException.class);
            assertThatThrownBy(() -> decoder.decode(token(key, "https://wrong.example", "platform",
                    Instant.now().plusSeconds(120)))).isInstanceOf(JwtException.class);
            var otherPair = generator.generateKeyPair();
            RSAKey other = new RSAKey.Builder((RSAPublicKey) otherPair.getPublic())
                    .privateKey((RSAPrivateKey) otherPair.getPrivate()).keyID("test").build();
            assertThatThrownBy(() -> decoder.decode(token(other, issuer, "platform", Instant.now().plusSeconds(120))))
                    .isInstanceOf(JwtException.class);
        } finally {
            server.stop(0);
        }
    }

    private String token(RSAKey key, String issuer, String audience, Instant expiration) throws Exception {
        var builder = new JWTClaimsSet.Builder().issuer(issuer).subject("user");
        if (audience != null) builder.audience(audience);
        if (expiration != null) builder.expirationTime(Date.from(expiration));
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test").build(),
                builder.build());
        jwt.sign(new RSASSASigner(key));
        return jwt.serialize();
    }
}
