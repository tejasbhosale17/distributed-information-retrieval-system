package com.retrieval.search;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {"search.issuer=https://issuer.example", "search.audience=search",
        "management.endpoints.web.exposure.include=health,prometheus"})
@AutoConfigureMockMvc
@org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability
class SearchControllerTest {
    @Autowired MockMvc mvc;
    @MockitoBean JwtDecoder decoder;
    @MockitoBean OpenSearchClient client;
    @MockitoBean EmbeddingClient embedding;

    @Test void prometheusEndpointCanBeScrapedWhenExplicitlyEnabled() throws Exception {
        mvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("jvm_memory_used_bytes")));
    }

    @Test void requiresAuthenticationAndScope() throws Exception {
        mvc.perform(post("/api/v1/search/keyword").contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"a\"}"))
                .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.error.code").value("UNAUTHENTICATED"))
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(header().exists("X-Correlation-ID"));
        mvc.perform(post("/api/v1/search/keyword").with(jwt()).contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"a\"}"))
                .andExpect(status().isForbidden()).andExpect(jsonPath("$.error.code").value("FORBIDDEN"));
    }

    @Test void validatesUnknownFieldsAndPagination() throws Exception {
        for (String body : List.of("{\"query\":\"x\",\"size\":101}", "{\"query\":\"x\",\"from\":9991}",
                "{\"query\":\"x\",\"filters\":{\"metadata\":[\"x\"]}}", "{\"query\":\"x\",\"extra\":1}",
                "{\"query\":\" \",\"size\":1}", "{\"query\":\"x\",\"size\":\"10\"}",
                "{\"query\":\"x\",\"mode\":1}", "{\"query\":\"x\",\"size\":1.5}",
                "{\"query\":\"x\",\"filters\":{\"documentVersion\":[null]}}")) {
            mvc.perform(post("/api/v1/search/keyword").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                    .contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
        }
        verifyNoInteractions(client);
    }

    @Test void defaultsAndExplainUseSameSearch() throws Exception {
        when(client.search(any(), anyBoolean(), anyString())).thenReturn(
                new SearchResponse("abc", "KEYWORD", 1, "BYPASS", 0, List.of()));
        mvc.perform(post("/api/v1/search/explain").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                .header("X-Correlation-ID", "abc").contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"hello\"}"))
                .andExpect(status().isOk()).andExpect(header().string("X-Correlation-ID", "abc"));
        verify(client).search(argThat(r -> r.from() == 0 && r.size() == 10), eq(true), eq("abc"));
    }

    @Test void dependencyErrorsAreSanitized() throws Exception {
        when(client.search(any(), anyBoolean(), anyString())).thenThrow(
                new DependencyException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "SEARCH_DEPENDENCY_FAILURE", "Search dependency failed"));
        mvc.perform(post("/api/v1/search/keyword").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                .header("X-Correlation-ID", "id-1").contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"secret\"}"))
                .andExpect(status().isServiceUnavailable()).andExpect(header().string("Retry-After", "1"))
                .andExpect(jsonPath("$.error.correlationId").value("id-1"))
                .andExpect(jsonPath("$.error.message").value("Search dependency failed"));
    }

    @Test void everySearchRouteRequiresScopeAndRejectsMismatchedMode() throws Exception {
        for (String path : List.of("/api/v1/search", "/api/v1/search/semantic", "/api/v1/search/hybrid",
                "/api/v1/search/keyword", "/api/v1/search/explain", "/api/v1/search/other")) {
            mvc.perform(post(path).with(jwt()).contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"a\"}"))
                    .andExpect(status().isForbidden());
        }
        mvc.perform(post("/api/v1/search/semantic").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                .contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"a\",\"mode\":\"HYBRID\"}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/search").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                .contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"a\",\"mode\":\"SEMANTIC\",\"from\":100}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/search/semantic").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                .contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"a\",\"ranking\":{\"semanticCandidates\":1001}}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(client, embedding);
    }

    @Test void keywordRetainsCompatibilityWithPreviouslyIgnoredLargeRankingValues() throws Exception {
        when(client.search(any(), anyBoolean(), anyString())).thenReturn(
                new SearchResponse("id", "KEYWORD", 0, "BYPASS", 0, List.of()));
        mvc.perform(post("/api/v1/search/keyword").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"query\":\"a\",\"ranking\":{\"semanticCandidates\":1001,\"rrfK\":10001}}"))
                .andExpect(status().isOk());
    }

    @Test void hybridFailsClosedWhenEmbeddingUnavailable() throws Exception {
        when(embedding.embed(anyString())).thenThrow(new DependencyException(
                org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "EMBEDDING_UNAVAILABLE", "Embedding dependency unavailable"));
        mvc.perform(post("/api/v1/search").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read")))
                .contentType(MediaType.APPLICATION_JSON).content("{\"query\":\"a\",\"mode\":\"HYBRID\"}"))
                .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.error.code").value("EMBEDDING_UNAVAILABLE"));
        verifyNoInteractions(client);
    }

    @Test void dispatchesSemanticAndHybridAndReportsCandidateTotals() throws Exception {
        SearchResponse.Hit a = new SearchResponse.Hit("a", 1, "A", null, null, 2, null, null, null, null);
        SearchResponse.Hit b = new SearchResponse.Hit("b", 1, "B", null, null, 1, null, null, null, null);
        when(embedding.embed("hello")).thenReturn(new double[]{1, 0});
        when(client.semanticCandidates(any(), any(), anyInt(), any(), anyString())).thenReturn(
                new SearchResponse("old", "KEYWORD", 1, "BYPASS", 99, List.of(a, b)));
        when(client.keywordCandidates(any(), anyInt(), any(), anyString())).thenReturn(
                new SearchResponse("old", "KEYWORD", 1, "BYPASS", 200, List.of(b)));
        var user = jwt().authorities(new SimpleGrantedAuthority("SCOPE_search.read"));
        mvc.perform(post("/api/v1/search/semantic").with(user).contentType(MediaType.APPLICATION_JSON)
                .content("{\"query\":\"hello\",\"size\":1,\"from\":1,\"explain\":true}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.mode").value("SEMANTIC"))
                .andExpect(jsonPath("$.total").value(2)).andExpect(jsonPath("$.hits[0].documentId").value("b"))
                .andExpect(jsonPath("$.ranking.semanticCandidates").value(100));
        mvc.perform(post("/api/v1/search").with(user).contentType(MediaType.APPLICATION_JSON)
                .content("{\"query\":\"hello\",\"mode\":\"HYBRID\",\"explain\":true,\"ranking\":{\"rrfK\":10,\"bm25Candidates\":2,\"semanticCandidates\":2}}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/search").with(user).contentType(MediaType.APPLICATION_JSON)
                .content("{\"query\":\"hello\",\"mode\":\"HYBRID\",\"size\":2,\"explain\":true,\"ranking\":{\"rrfK\":10,\"bm25Candidates\":2,\"semanticCandidates\":2}}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.mode").value("HYBRID"))
                .andExpect(jsonPath("$.total").value(2)).andExpect(jsonPath("$.hits[0].documentId").value("b"))
                .andExpect(jsonPath("$.ranking.rrfK").value(10));
        verify(client).keywordCandidates(any(), eq(2), any(), anyString());
    }
}
