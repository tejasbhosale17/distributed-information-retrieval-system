package com.retrieval.platform.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

@Configuration
class InfrastructureConfiguration {
    @Bean
    S3Client s3Client(@Value("${ingestion.storage.endpoint}") URI endpoint,
                      @Value("${ingestion.storage.access-key}") String accessKey,
                      @Value("${ingestion.storage.secret-key}") String secretKey,
                      @Value("${ingestion.storage.region:us-east-1}") String region) {
        return S3Client.builder().endpointOverride(endpoint).region(Region.of(region))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey)))
                .overrideConfiguration(ClientOverrideConfiguration.builder().apiCallTimeout(Duration.ofSeconds(30)).build())
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build()).build();
    }

    @Bean
    SecurityFilterChain security(HttpSecurity http, ObjectMapper json) throws Exception {
        return http.csrf(csrf -> csrf.disable())
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/health", "/actuator/health/**", "/actuator/prometheus").permitAll()
                        .requestMatchers("/api/v1/control/**").hasAuthority("SCOPE_control.admin")
                        .requestMatchers(org.springframework.http.HttpMethod.GET, "/api/v1/documents/**")
                        .hasAuthority("SCOPE_documents.read")
                        .requestMatchers("/api/v1/documents/**").hasAuthority("SCOPE_documents.write")
                        .anyRequest().denyAll())
                .oauth2ResourceServer(oauth -> oauth.jwt(Customizer.withDefaults())
                        .authenticationEntryPoint((request, response, error) -> {
                            response.setStatus(401);
                            response.setHeader("WWW-Authenticate", "Bearer");
                            response.setContentType("application/json");
                            json.writeValue(response.getOutputStream(), Map.of("error", Map.of(
                                    "code", "UNAUTHENTICATED", "message", "Authentication is required",
                                    "correlationId", MDC.get("correlationId"), "retryable", false, "details", List.of())));
                        })
                        .accessDeniedHandler((request, response, error) -> {
                            response.setStatus(403);
                            response.setContentType("application/json");
                            json.writeValue(response.getOutputStream(), Map.of("error", Map.of(
                                    "code", "FORBIDDEN", "message", "Insufficient permission",
                                    "correlationId", MDC.get("correlationId"), "retryable", false, "details", List.of())));
                        }))
                .build();
    }
}
