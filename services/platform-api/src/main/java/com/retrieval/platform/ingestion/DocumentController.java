package com.retrieval.platform.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.Valid;
import java.io.IOException;
import java.security.Principal;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

@RestController
@RequestMapping("/api/v1/documents")
class DocumentController {
    private final IngestionService service;

    DocumentController(IngestionService service) {
        this.service = service;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<JsonNode> create(@RequestHeader("Idempotency-Key") String key, Principal principal,
                                  @Valid @RequestBody DocumentRequest request) {
        return ResponseEntity.accepted().body(service.create(principal.getName(), key, request, null));
    }

    @PostMapping(consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    ResponseEntity<JsonNode> upload(@RequestHeader("Idempotency-Key") String key, Principal principal,
                                  @Valid @RequestPart("document") DocumentRequest request,
                                  @RequestPart("file") MultipartFile file) throws IOException {
        return ResponseEntity.accepted().body(service.create(principal.getName(), key, request, file.getBytes()));
    }

    @PostMapping(value = "/bulk", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<JsonNode> bulk(@RequestHeader("Idempotency-Key") String key, Principal principal,
                                @Valid @RequestBody BulkRequest request) {
        return ResponseEntity.accepted().body(service.bulk(principal.getName(), key, request));
    }

    @PutMapping(value = "/{id}", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<JsonNode> update(@PathVariable UUID id, @RequestHeader("Idempotency-Key") String key,
                                  @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
                                  Principal principal, @Valid @RequestBody DocumentRequest request) {
        return ResponseEntity.accepted().body(service.update(principal.getName(), key, id, ifMatch, request, null));
    }

    @PutMapping(value = "/{id}", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    ResponseEntity<JsonNode> updateUpload(@PathVariable UUID id, @RequestHeader("Idempotency-Key") String key,
                                        @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
                                        Principal principal, @Valid @RequestPart("document") DocumentRequest request,
                                        @RequestPart("file") MultipartFile file) throws IOException {
        return ResponseEntity.accepted().body(service.update(principal.getName(), key, id, ifMatch, request, file.getBytes()));
    }

    @DeleteMapping("/{id}")
    ResponseEntity<JsonNode> delete(@PathVariable UUID id, @RequestHeader("Idempotency-Key") String key,
                                  @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
                                  @RequestParam(defaultValue = "false") boolean force, Principal principal) {
        return ResponseEntity.accepted().body(service.delete(principal.getName(), key, id, ifMatch, force));
    }

    @GetMapping("/{id}")
    ResponseEntity<Map<String, Object>> document(@PathVariable UUID id) {
        Map<String, Object> document = service.document(id);
        return ResponseEntity.ok().eTag(document.get("currentVersion").toString()).body(document);
    }

    @GetMapping("/{id}/status")
    Map<String, Object> status(@PathVariable UUID id) {
        return service.status(id);
    }
}
