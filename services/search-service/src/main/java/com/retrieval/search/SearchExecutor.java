package com.retrieval.search;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.Set;
import io.micrometer.core.instrument.Metrics;
import org.springframework.security.authentication.AnonymousAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Component;

@Component
class SearchExecutor {
    private final OpenSearchClient client;
    private final EmbeddingClient embeddings;
    private final SearchCache cache;
    private final SemanticProperties p;
    private final SearchProperties search;

    SearchExecutor(OpenSearchClient client, EmbeddingClient embeddings, SearchCache cache,
            SemanticProperties p, SearchProperties search) {
        this.client = client; this.embeddings = embeddings; this.cache = cache; this.p = p; this.search = search;
    }
    record Effective(SearchRequest.Mode mode, SearchRequest request, boolean explain, int rrfK,
            int bm25Candidates, int semanticCandidates, String model, String revision, int dimension,
            String endpoint, String alias, String generation, double titleBoost, double contentBoost, String subject, List<String> scopes) {}

    SearchResponse run(SearchRequest request, SearchRequest.Mode mode, boolean explain, String id, Authentication auth) {
        if (request.mode() != null && request.mode() != mode) throw new InvalidSearchRequest();
        SearchRequest.Ranking ranking = request.ranking();
        int k = ranking != null && ranking.rrfK() != null ? ranking.rrfK() : p.rrfK();
        int bm = ranking != null && ranking.bm25Candidates() != null ? ranking.bm25Candidates() : p.bm25Candidates();
        int sem = ranking != null && ranking.semanticCandidates() != null ? ranking.semanticCandidates() : p.semanticCandidates();
        int window = request.from() + request.size();
        if ((mode != SearchRequest.Mode.KEYWORD && (k > 10000 || bm > 1000 || sem > 1000))
                || (mode == SearchRequest.Mode.SEMANTIC && window > sem)
                || (mode == SearchRequest.Mode.HYBRID && window > bm + sem))
            throw new InvalidSearchRequest();
        String subject = auth == null || !auth.isAuthenticated() || auth instanceof AnonymousAuthenticationToken
                ? null : auth.getName();
        List<String> scopes = auth == null ? List.of() : auth.getAuthorities().stream()
                .map(a -> a.getAuthority()).sorted().toList();
        SearchRequest canonical = new SearchRequest(request.query(), request.size(), request.from(), canonicalFilters(request.filters()),
                request.highlight(), request.phrase(), explain, new SearchRequest.Ranking(k, bm, sem), mode);
        String key = subject == null || subject.isBlank() ? null : cache.key(new Effective(mode, canonical, explain,
                k, bm, sem, p.model(), p.revision(), p.dimension(), search.opensearchUrl(), search.readAlias(), p.indexGeneration(),
                search.titleBoost(), search.contentBoost(), subject, scopes));
        SearchResponse cached = cache.get(key);
        Metrics.counter("retrieval.search.cache.lookups", "result",
                key == null ? "bypass" : cached != null && mode.name().equals(cached.mode()) ? "hit" : "miss").increment();
        if (cached != null && mode.name().equals(cached.mode()))
            return new SearchResponse(id, cached.mode(), cached.tookMs(), "HIT", cached.total(), cached.hits(), cached.ranking());
        SearchResponse result;
        if (mode == SearchRequest.Mode.KEYWORD) {
            result = client.search(request, explain, id);
        } else {
            long start = System.nanoTime();
            double[] vector = embeddings.embed(request.query());
            SearchResponse semantic = client.semanticCandidates(request, vector, sem, p, id);
            List<SearchResponse.Hit> hits;
            if (mode == SearchRequest.Mode.HYBRID) {
                SearchResponse keyword = client.keywordCandidates(request, bm, p, id);
                hits = fuse(keyword.hits(), semantic.hits(), k);
            } else hits = semantic.hits();
            int from = Math.min(request.from(), hits.size());
            int to = Math.min(window, hits.size());
            result = new SearchResponse(id, mode.name(), (System.nanoTime() - start) / 1_000_000,
                    "BYPASS", hits.size(), List.copyOf(hits.subList(from, to)),
                    explain ? new SearchResponse.RankingInfo(k, bm, sem) : null);
        }
        boolean stored = cache.put(key, new SearchResponse(null, result.mode(), result.tookMs(), "BYPASS", result.total(), result.hits(), result.ranking()));
        return new SearchResponse(id, result.mode(), result.tookMs(), stored ? "MISS" : "BYPASS", result.total(), result.hits(), result.ranking());
    }
    static List<SearchResponse.Hit> fuse(List<SearchResponse.Hit> keyword, List<SearchResponse.Hit> semantic, int k) {
        Map<String, SearchResponse.Hit> documents = new HashMap<>();
        Map<String, Double> scores = new HashMap<>();
        for (List<SearchResponse.Hit> list : List.of(keyword, semantic)) {
            Set<String> seen = new HashSet<>();
            for (int i = 0; i < list.size(); i++) {
                SearchResponse.Hit hit = list.get(i);
                SearchResponse.Hit previous = documents.putIfAbsent(hit.documentId(), hit);
                if (!seen.add(hit.documentId()) || (previous != null && previous.documentVersion() != hit.documentVersion()))
                    throw new DependencyException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE,
                            "SEARCH_DEPENDENCY_FAILURE", "Search dependency failed");
                scores.merge(hit.documentId(), 1.0 / (k + i + 1.0), Double::sum);
            }
        }
        List<SearchResponse.Hit> result = new ArrayList<>();
        documents.forEach((id, h) -> result.add(new SearchResponse.Hit(h.documentId(), h.documentVersion(),
                h.title(), h.snippet(), h.source(), scores.get(id), h.metadata(), h.highlights(),
                h.matchedQueries(), h.explanation())));
        result.sort(Comparator.comparingDouble(SearchResponse.Hit::score).reversed().thenComparing(SearchResponse.Hit::documentId));
        return result;
    }
    private static SearchRequest.Filters canonicalFilters(SearchRequest.Filters f) {
        if (f == null) return null;
        List<String> language = canonical(f.language()), source = canonical(f.source()), mime = canonical(f.mimeType()),
                id = canonical(f.documentId());
        List<Long> version = canonical(f.documentVersion());
        if (language == null && source == null && mime == null && id == null && version == null) return null;
        return new SearchRequest.Filters(language, source, mime, id, version);
    }
    private static <T extends Comparable<? super T>> List<T> canonical(List<T> values) {
        return values == null || values.isEmpty() ? null : values.stream().distinct().sorted().toList();
    }
}
