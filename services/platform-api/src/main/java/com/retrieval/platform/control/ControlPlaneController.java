package com.retrieval.platform.control;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.security.Principal;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.validation.annotation.Validated;

@RestController
@RequestMapping("/api/v1/control")
@Validated
class ControlPlaneController {
    private final ControlPlaneService service;
    private final OpenSearchReconciliation reconciler;
    private final String activeIndex;

    ControlPlaneController(ControlPlaneService service, OpenSearchReconciliation reconciler,
            @Value("${control-plane.index-name:documents-indexer-v2}") String activeIndex) {
        this.service = service;
        this.reconciler = reconciler;
        this.activeIndex = activeIndex;
    }

    @GetMapping("/jobs")
    Object jobs(@RequestParam(required = false) String state,
                @RequestParam(defaultValue = "0") @Min(0) int offset,
                @RequestParam(defaultValue = "50") @Min(1) @Max(200) int limit) {
        return Map.of("jobs", service.jobs(state, offset, limit), "offset", offset, "limit", limit);
    }

    @GetMapping("/jobs/{jobId}")
    Map<String, Object> job(@PathVariable UUID jobId) { return service.job(jobId); }

    @PostMapping("/jobs/{jobId}/replay")
    Map<String, Object> replay(@PathVariable UUID jobId, Principal principal) {
        return service.replay(jobId, principal.getName());
    }

    @GetMapping("/dead-letters")
    Object deadLetters(@RequestParam(defaultValue = "0") @Min(0) int offset,
                       @RequestParam(defaultValue = "50") @Min(1) @Max(200) int limit) {
        return Map.of("deadLetters", service.deadLetters(offset, limit), "offset", offset, "limit", limit);
    }

    @PostMapping("/reindex")
    Map<String, Object> reindex(@Valid @RequestBody ReindexRequest request, Principal principal) {
        if (request.indexName() != null && !request.indexName().equals(activeIndex))
            throw new com.retrieval.platform.ingestion.ApiException(
                    org.springframework.http.HttpStatus.CONFLICT, "INDEX_NOT_ACTIVE",
                    "This operation only queues reprocessing into the configured active index", false);
        return service.reindex(request.documentId(), request.limit(), principal.getName());
    }

    @PostMapping("/reconcile")
    Map<String, Object> reconcile(@Valid @RequestBody ReconcileRequest request, Principal principal) {
        return service.reconcile(request.limit(), principal.getName(), reconciler);
    }

    @GetMapping("/reconciliations/{runId}")
    Map<String, Object> reconciliation(@PathVariable UUID runId) { return service.reconciliation(runId); }

    @PostMapping("/pipeline/pause")
    Map<String, Object> pause(@Valid @RequestBody(required = false) PipelineRequest request, Principal principal) {
        return service.pipeline(true, request == null ? null : request.reason(), principal.getName());
    }

    @PostMapping("/pipeline/resume")
    Map<String, Object> resume(@Valid @RequestBody(required = false) PipelineRequest request, Principal principal) {
        return service.pipeline(false, request == null ? null : request.reason(), principal.getName());
    }

    @GetMapping("/stats")
    Map<String, Object> statistics() { return service.statistics(); }

    record ReindexRequest(
            @Pattern(regexp = "[a-z0-9][a-z0-9._-]{0,254}") String indexName,
            UUID documentId,
            @Min(1) @Max(500) Integer batchSize) {
        int limit() { return batchSize == null ? 100 : batchSize; }
    }

    record ReconcileRequest(@Min(1) @Max(500) Integer batchSize) {
        int limit() { return batchSize == null ? 100 : batchSize; }
    }

    record PipelineRequest(@Size(max = 500) String reason) {}
}
