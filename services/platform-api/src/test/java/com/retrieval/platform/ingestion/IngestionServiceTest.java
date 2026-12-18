package com.retrieval.platform.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;

class IngestionServiceTest {
    private final JdbcTemplate db = mock(JdbcTemplate.class);
    private final ObjectStorage storage = mock(ObjectStorage.class);
    private final IngestionService service = new IngestionService(db, storage, new ObjectMapper());

    @Test
    void hashesContentWithSha256() {
        assertThat(IngestionService.sha256("abc".getBytes(StandardCharsets.UTF_8)))
                .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    @Test
    void rejectsUnsafeUrlAndUnsupportedTypesBeforeStorage() {
        var url = new DocumentRequest("title", "source", null, "text/plain", null, Map.of(), null, "http://127.0.0.1");
        assertThatThrownBy(() -> service.create("user", "key", url, null))
                .isInstanceOf(ApiException.class).hasMessageContaining("URL ingestion is not enabled");
        var unsupported = new DocumentRequest("title", "source", null, "application/zip", null, Map.of(), "data", null);
        assertThatThrownBy(() -> service.create("user", "key", unsupported, null))
                .isInstanceOf(ApiException.class).hasMessageContaining("Unsupported");
        verify(storage, never()).put(anyString(), any(), anyString());
    }

    @Test
    void rejectsInvalidPdfAndInvalidJson() {
        var pdf = new DocumentRequest("title", "source", null, "application/pdf", null, Map.of(), "not a pdf", null);
        var json = new DocumentRequest("title", "source", null, "application/json", null, Map.of(), "{", null);
        assertThatThrownBy(() -> service.create("user", "key", pdf, null)).isInstanceOf(ApiException.class);
        assertThatThrownBy(() -> service.create("user", "key", json, null)).isInstanceOf(ApiException.class);
        verify(storage, never()).put(anyString(), any(), anyString());
    }

    @Test
    void rejectsMissingOrUnsafeIdempotencyKey() {
        var request = new DocumentRequest("title", "source", null, "text/plain", null, Map.of(), "content", null);
        assertThatThrownBy(() -> service.create("user", "", request, null))
                .isInstanceOf(ApiException.class).hasMessageContaining("Idempotency-Key");
        assertThatThrownBy(() -> service.create("user", "bad key", request, null))
                .isInstanceOf(ApiException.class).hasMessageContaining("Idempotency-Key");
        verify(storage, never()).put(anyString(), any(), anyString());
    }

    @Test
    void storageFailureDoesNotInsertMetadataOrOutbox() {
        when(db.query(anyString(), org.mockito.ArgumentMatchers.<org.springframework.jdbc.core.RowMapper<Map.Entry<String, String>>>any(),
                any(), any(), any(), any())).thenReturn(List.of());
        doThrow(new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "STORAGE_UNAVAILABLE", "unavailable", true))
                .when(storage).put(anyString(), any(), anyString());
        var request = new DocumentRequest("title", "source", null, "text/plain", null, Map.of(), "content", null);
        assertThatThrownBy(() -> service.create("user", "key", request, null))
                .isInstanceOf(ApiException.class).hasMessage("unavailable");
        verify(db, never()).update(anyString(), org.mockito.ArgumentMatchers.<Object[]>any());
    }
}
