package com.retrieval.search;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtDecoders;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;

@Configuration
class SecurityConfiguration {
    @Bean
    @ConditionalOnMissingBean(JwtDecoder.class)
    JwtDecoder jwtDecoder(SearchProperties p) {
        NimbusJwtDecoder decoder = JwtDecoders.fromIssuerLocation(p.issuer());
        OAuth2TokenValidator<Jwt> audience = jwt -> jwt.getAudience() != null && jwt.getAudience().contains(p.audience())
                ? OAuth2TokenValidatorResult.success()
                : OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token"));
        OAuth2TokenValidator<Jwt> expiration = jwt -> jwt.getExpiresAt() != null
                ? OAuth2TokenValidatorResult.success()
                : OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token"));
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                JwtValidators.createDefaultWithIssuer(p.issuer()), audience, expiration));
        return decoder;
    }

    @Bean
    SecurityFilterChain security(HttpSecurity http, ObjectMapper mapper) throws Exception {
        return http.csrf(csrf -> csrf.disable())
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(a -> a.requestMatchers("/actuator/health", "/actuator/health/**", "/actuator/prometheus")
                        .permitAll().requestMatchers("/api/v1/search", "/api/v1/search/**")
                        .hasAuthority("SCOPE_search.read").anyRequest().hasAuthority("SCOPE_search.read"))
                .exceptionHandling(e -> e.authenticationEntryPoint((req, res, ex) ->
                                ApiErrors.write(mapper, req, res, 401, "UNAUTHENTICATED", "Authentication required", false))
                        .accessDeniedHandler((req, res, ex) ->
                                ApiErrors.write(mapper, req, res, 403, "FORBIDDEN", "Insufficient permission", false)))
                .oauth2ResourceServer(o -> o.jwt(Customizer.withDefaults())
                        .authenticationEntryPoint((req, res, ex) ->
                                ApiErrors.write(mapper, req, res, 401, "UNAUTHENTICATED", "Authentication required", false))
                        .accessDeniedHandler((req, res, ex) ->
                                ApiErrors.write(mapper, req, res, 403, "FORBIDDEN", "Insufficient permission", false)))
                .build();
    }
}
