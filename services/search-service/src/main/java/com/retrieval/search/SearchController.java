package com.retrieval.search;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/search")
class SearchController {
    private final OpenSearchClient client;
    SearchController(OpenSearchClient client) { this.client = client; }

    @PostMapping("/keyword")
    SearchResponse keyword(@Valid @RequestBody SearchRequest request, HttpServletRequest http) {
        return client.search(request, request.explain(), (String) http.getAttribute(ApiErrors.HEADER));
    }
    @PostMapping("/explain")
    SearchResponse explain(@Valid @RequestBody SearchRequest request, HttpServletRequest http) {
        return client.search(request, true, (String) http.getAttribute(ApiErrors.HEADER));
    }
}
