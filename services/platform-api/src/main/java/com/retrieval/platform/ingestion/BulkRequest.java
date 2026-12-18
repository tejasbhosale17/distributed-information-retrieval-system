package com.retrieval.platform.ingestion;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;

public record BulkRequest(@NotEmpty @Size(max = 100) List<@NotNull @Valid DocumentRequest> documents,
                          boolean continueOnError) {
}
