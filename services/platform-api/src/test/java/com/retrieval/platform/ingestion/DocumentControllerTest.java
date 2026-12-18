package com.retrieval.platform.ingestion;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(value = DocumentController.class, properties = {
        "JWT_ISSUER_URI=https://issuer.example", "JWT_AUDIENCE=platform-api"
})
@Import(InfrastructureConfiguration.class)
class DocumentControllerTest {
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @MockBean IngestionService service;
    @MockBean JwtDecoder jwtDecoder;
    @MockBean software.amazon.awssdk.services.s3.S3Client s3;

    private static final String REQUEST = """
            {"title":"Title","source":"dataset","mimeType":"text/plain","content":"body"}
            """;

    @Test
    void requiresAuthenticationAndWriteScope() throws Exception {
        mvc.perform(post("/api/v1/documents").contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", "one").content(REQUEST)).andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/documents").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_documents.read")))
                .contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", "one").content(REQUEST))
                .andExpect(status().isForbidden()).andExpect(jsonPath("$.error.code").value("FORBIDDEN"));
    }

    @Test
    void acceptedRequestReturns202AndCorrelationId() throws Exception {
        when(service.create(any(), eq("one"), any(), eq(null)))
                .thenReturn(json.readTree("{\"documentId\":\"abc\",\"status\":\"PENDING_OUTBOX\"}"));
        mvc.perform(post("/api/v1/documents").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_documents.write")))
                .contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", "one")
                .header("X-Correlation-ID", "test-123").content(REQUEST))
                .andExpect(status().isAccepted()).andExpect(header().string("X-Correlation-ID", "test-123"))
                .andExpect(jsonPath("$.status").value("PENDING_OUTBOX"));
    }

    @Test
    void rejectsInvalidMetadata() throws Exception {
        mvc.perform(post("/api/v1/documents").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_documents.write")))
                .contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", "one")
                .content("{\"title\":\"\",\"source\":\"dataset\",\"mimeType\":\"text/plain\",\"content\":\"body\"}"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
    }

    @Test
    void rejectsUnknownFields() throws Exception {
        mvc.perform(post("/api/v1/documents").with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_documents.write")))
                .contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", "one")
                .content("{\"title\":\"title\",\"source\":\"dataset\",\"mimeType\":\"text/plain\",\"content\":\"body\",\"unexpected\":true}"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
    }
}
