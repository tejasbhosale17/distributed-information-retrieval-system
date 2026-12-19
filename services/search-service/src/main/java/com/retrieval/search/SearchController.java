package com.retrieval.search;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.security.core.Authentication;

@RestController
@RequestMapping("/api/v1/search")
class SearchController {
    private final SearchExecutor executor;
    SearchController(SearchExecutor executor) { this.executor = executor; }

    @PostMapping
    SearchResponse dispatch(@Valid @RequestBody SearchRequest request, HttpServletRequest http, Authentication auth) {
        SearchRequest.Mode mode = request.mode() == null ? SearchRequest.Mode.KEYWORD : request.mode();
        return executor.run(request, mode, request.explain(), (String) http.getAttribute(ApiErrors.HEADER), auth);
    }

    @PostMapping("/keyword")
    SearchResponse keyword(@Valid @RequestBody SearchRequest request, HttpServletRequest http, Authentication auth) {
        return executor.run(request, SearchRequest.Mode.KEYWORD, request.explain(), (String) http.getAttribute(ApiErrors.HEADER), auth);
    }
    @PostMapping("/explain")
    SearchResponse explain(@Valid @RequestBody SearchRequest request, HttpServletRequest http, Authentication auth) {
        return executor.run(request, SearchRequest.Mode.KEYWORD, true, (String) http.getAttribute(ApiErrors.HEADER), auth);
    }
    @PostMapping("/semantic")
    SearchResponse semantic(@Valid @RequestBody SearchRequest request, HttpServletRequest http, Authentication auth) {
        return executor.run(request, SearchRequest.Mode.SEMANTIC, request.explain(), (String) http.getAttribute(ApiErrors.HEADER), auth);
    }
    @PostMapping("/hybrid")
    SearchResponse hybrid(@Valid @RequestBody SearchRequest request, HttpServletRequest http, Authentication auth) {
        return executor.run(request, SearchRequest.Mode.HYBRID, request.explain(), (String) http.getAttribute(ApiErrors.HEADER), auth);
    }
}
