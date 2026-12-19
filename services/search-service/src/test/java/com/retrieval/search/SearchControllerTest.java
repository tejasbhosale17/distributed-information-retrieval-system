package com.retrieval.search;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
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

@SpringBootTest(properties = {"search.issuer=https://issuer.example", "search.audience=search"})
@AutoConfigureMockMvc
class SearchControllerTest {
    @Autowired MockMvc mvc;
    @MockitoBean JwtDecoder decoder;
    @MockitoBean OpenSearchClient client;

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
}
