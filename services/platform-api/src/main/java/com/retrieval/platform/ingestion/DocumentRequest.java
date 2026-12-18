package com.retrieval.platform.ingestion;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.Map;

public record DocumentRequest(
        @NotBlank @Size(max = 500) String title,
        @NotBlank @Size(max = 200) String source,
        @Size(max = 2048) String sourceUri,
        @NotBlank @Size(max = 100) String mimeType,
        @Size(max = 20) String languageHint,
        Map<String, Object> metadata,
        String content,
        String url) {
}
