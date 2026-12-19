package com.retrieval.algorithms;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.TreeMap;

/**
 * An immutable in-memory snapshot. See the module README for scoring formulas.
 */
public final class InvertedIndex {
    private static final Comparator<SearchResult> BEST_FIRST =
            Comparator.comparingDouble(SearchResult::score).reversed().thenComparing(SearchResult::documentId);
    private static final Comparator<SearchResult> WORST_FIRST = BEST_FIRST.reversed();

    private final Map<String, Integer> documentLengths;
    private final Map<String, List<Posting>> postings;
    private final Map<String, Double> documentNorms;
    private final double averageDocumentLength;

    public InvertedIndex(Map<String, String> documents) {
        Objects.requireNonNull(documents, "documents");
        Map<String, Integer> lengths = new TreeMap<>();
        Map<String, Map<String, List<Integer>>> occurrences = new TreeMap<>();
        long totalLength = 0;
        for (Map.Entry<String, String> document : documents.entrySet()) {
            String id = Objects.requireNonNull(document.getKey(), "document ID");
            if (id.isBlank()) {
                throw new IllegalArgumentException("document ID must not be blank");
            }
            List<String> tokens = Analyzer.tokenize(document.getValue());
            lengths.put(id, tokens.size());
            totalLength += tokens.size();
            for (int position = 0; position < tokens.size(); position++) {
                occurrences.computeIfAbsent(tokens.get(position), ignored -> new TreeMap<>())
                        .computeIfAbsent(id, ignored -> new ArrayList<>()).add(position);
            }
        }
        documentLengths = Collections.unmodifiableMap(lengths);
        averageDocumentLength = lengths.isEmpty() ? 0.0 : (double) totalLength / lengths.size();

        Map<String, List<Posting>> builtPostings = new TreeMap<>();
        for (Map.Entry<String, Map<String, List<Integer>>> term : occurrences.entrySet()) {
            List<Posting> list = new ArrayList<>();
            term.getValue().forEach((id, positions) -> list.add(new Posting(id, positions)));
            builtPostings.put(term.getKey(), List.copyOf(list));
        }
        postings = Collections.unmodifiableMap(builtPostings);

        Map<String, Double> squaredNorms = new HashMap<>();
        postings.forEach((term, list) -> {
            double idf = idfForDocumentFrequency(list.size());
            for (Posting posting : list) {
                double weight = posting.termFrequency() * idf;
                squaredNorms.merge(posting.documentId(), weight * weight, Double::sum);
            }
        });
        squaredNorms.replaceAll((id, norm) -> Math.sqrt(norm));
        documentNorms = Map.copyOf(squaredNorms);
    }

    public int documentCount() {
        return documentLengths.size();
    }

    public Map<String, Integer> documentLengths() {
        return documentLengths;
    }

    public double averageDocumentLength() {
        return averageDocumentLength;
    }

    /** A single analyzed term is required; absent terms return an empty list. */
    public List<Posting> postings(String term) {
        return postings.getOrDefault(singleTerm(term), List.of());
    }

    /** Smoothed IDF, including for terms absent from the index. */
    public double idf(String term) {
        return idfForDocumentFrequency(postings(term).size());
    }

    private double idfForDocumentFrequency(int documentFrequency) {
        return Math.log((documentCount() + 1.0) / (documentFrequency + 1.0)) + 1.0;
    }

    /** TF-IDF cosine similarity; only documents sharing a query term are returned. */
    public List<SearchResult> searchTfIdf(String query, int k) {
        Map<String, Integer> terms = queryTerms(query, k);
        Map<String, Double> dotProducts = new HashMap<>();
        double queryNormSquared = 0;
        for (Map.Entry<String, Integer> term : terms.entrySet()) {
            List<Posting> list = postings.getOrDefault(term.getKey(), List.of());
            double idf = idfForDocumentFrequency(list.size());
            double queryWeight = term.getValue() * idf;
            queryNormSquared += queryWeight * queryWeight;
            for (Posting posting : list) {
                dotProducts.merge(posting.documentId(), queryWeight * posting.termFrequency() * idf, Double::sum);
            }
        }
        double queryNorm = Math.sqrt(queryNormSquared);
        dotProducts.replaceAll((id, dot) -> dot / (queryNorm * documentNorms.get(id)));
        return topK(dotProducts, k);
    }

    /** BM25 with configurable k1 and b; query term frequency multiplies each contribution. */
    public List<SearchResult> searchBm25(String query, int k, double k1, double b) {
        if (!Double.isFinite(k1) || k1 <= 0 || !Double.isFinite(b) || b < 0 || b > 1) {
            throw new IllegalArgumentException("k1 must be finite and positive; b must be finite and in [0, 1]");
        }
        Map<String, Integer> terms = queryTerms(query, k);
        Map<String, Double> scores = new HashMap<>();
        for (Map.Entry<String, Integer> term : terms.entrySet()) {
            List<Posting> list = postings.getOrDefault(term.getKey(), List.of());
            double idf = Math.log1p((documentCount() - list.size() + 0.5) / (list.size() + 0.5));
            for (Posting posting : list) {
                double tf = posting.termFrequency();
                double lengthFactor = 1 - b + b * documentLengths.get(posting.documentId()) / averageDocumentLength;
                // Equivalent forms avoid overflow for very large or very small k1.
                double saturation = k1 >= 1
                        ? tf * (1 + 1 / k1) / (tf / k1 + lengthFactor)
                        : tf * (k1 + 1) / (tf + k1 * lengthFactor);
                scores.merge(posting.documentId(), term.getValue() * idf * saturation, Double::sum);
            }
        }
        return topK(scores, k);
    }

    /** Returns document IDs containing all query tokens consecutively and in order. */
    public List<String> phraseSearch(String phrase) {
        List<String> terms = Analyzer.tokenize(phrase);
        if (terms.isEmpty()) {
            return List.of();
        }
        List<Posting> first = postings.getOrDefault(terms.get(0), List.of());
        List<Map<String, List<Integer>>> remaining = new ArrayList<>();
        for (int i = 1; i < terms.size(); i++) {
            Map<String, List<Integer>> byDocument = new HashMap<>();
            for (Posting posting : postings.getOrDefault(terms.get(i), List.of())) {
                byDocument.put(posting.documentId(), posting.positions());
            }
            remaining.add(byDocument);
        }
        List<String> matches = new ArrayList<>();
        for (Posting posting : first) {
            for (int start : posting.positions()) {
                boolean matched = true;
                for (int i = 0; i < remaining.size(); i++) {
                    List<Integer> positions = remaining.get(i).get(posting.documentId());
                    if (positions == null || Collections.binarySearch(positions, start + i + 1) < 0) {
                        matched = false;
                        break;
                    }
                }
                if (matched) {
                    matches.add(posting.documentId());
                    break;
                }
            }
        }
        return List.copyOf(matches);
    }

    private static String singleTerm(String text) {
        List<String> terms = Analyzer.tokenize(text);
        if (terms.size() != 1) {
            throw new IllegalArgumentException("expected exactly one analyzed term");
        }
        return terms.get(0);
    }

    private static Map<String, Integer> queryTerms(String query, int k) {
        Objects.requireNonNull(query, "query");
        if (k < 0) {
            throw new IllegalArgumentException("k must be nonnegative");
        }
        Map<String, Integer> terms = new TreeMap<>();
        for (String token : Analyzer.tokenize(query)) {
            terms.merge(token, 1, Integer::sum);
        }
        return terms;
    }

    private static List<SearchResult> topK(Map<String, Double> scores, int k) {
        if (k == 0) {
            return List.of();
        }
        PriorityQueue<SearchResult> heap = new PriorityQueue<>(WORST_FIRST);
        scores.forEach((id, score) -> {
            SearchResult candidate = new SearchResult(id, score);
            if (heap.size() < k) {
                heap.add(candidate);
            } else if (BEST_FIRST.compare(candidate, heap.peek()) < 0) {
                heap.poll();
                heap.add(candidate);
            }
        });
        List<SearchResult> results = new ArrayList<>(heap);
        results.sort(BEST_FIRST);
        return List.copyOf(results);
    }
}
