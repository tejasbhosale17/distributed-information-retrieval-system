package com.retrieval.algorithms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class InvertedIndexTest {
    private static final double EPSILON = 1e-12;

    @Test
    void tokenizesUnicodeLettersAndNumbersWithRootCaseAndPunctuationBoundaries() {
        assertEquals(List.of("hello", "world", "42", "café", "東京", "it", "s", "a", "b", "123"),
                Analyzer.tokenize("HELLO, world! 42 CAFÉ 東京 it's A_B 123"));
        assertEquals(List.of(), Analyzer.tokenize(" \t--!!!"));
        assertThrows(NullPointerException.class, () -> Analyzer.tokenize(null));
    }

    @Test
    void buildsSortedPostingsPositionsTermFrequenciesAndDocumentLengths() {
        InvertedIndex index = new InvertedIndex(Map.of(
                "z", "Red blue RED red",
                "a", "blue red",
                "empty", ""));

        assertEquals(3, index.documentCount());
        assertEquals(Map.of("a", 2, "z", 4, "empty", 0), index.documentLengths());
        assertEquals(2.0, index.averageDocumentLength(), EPSILON);
        assertEquals(List.of(new Posting("a", List.of(1)), new Posting("z", List.of(0, 2, 3))),
                index.postings("RED"));
        assertEquals(3, index.postings("red").get(1).termFrequency());
        assertEquals(List.of(), index.postings("missing"));
        assertEquals(Math.log(4.0 / 3.0) + 1, index.idf("red"), EPSILON);
        assertEquals(Math.log(4.0) + 1, index.idf("missing"), EPSILON);
    }

    @Test
    void tfIdfUsesCosineWithCompleteDocumentAndQueryVectorNorms() {
        InvertedIndex index = scoringIndex();
        double catIdf = Math.log(4.0 / 3.0) + 1;
        double dogIdf = 1.0;
        List<SearchResult> results = index.searchTfIdf("cat", 10);

        assertEquals(List.of("d1", "d2"), ids(results));
        assertEquals(2 * catIdf / Math.hypot(2 * catIdf, dogIdf), results.get(0).score(), EPSILON);
        assertEquals(catIdf / Math.hypot(catIdf, dogIdf), results.get(1).score(), EPSILON);
        assertEquals(results.get(0).score(), index.searchTfIdf("cat cat", 1).get(0).score(), EPSILON);
        assertTrue(index.searchTfIdf("cat absent", 1).get(0).score() < results.get(0).score());
    }

    @Test
    void bm25MatchesHandComputedScoresAndRespectsParametersAndQueryFrequency() {
        InvertedIndex index = scoringIndex();
        double idf = Math.log(1.6);
        List<SearchResult> results = index.searchBm25("cat", 10, 1.2, 0.75);

        assertEquals(List.of("d1", "d2"), ids(results));
        assertEquals(idf * 4.4 / (2 + 1.2 * 17.0 / 14), results.get(0).score(), EPSILON);
        assertEquals(idf * 2.2 / (1 + 1.2 * 25.0 / 28), results.get(1).score(), EPSILON);
        assertEquals(results.get(0).score() * 2, index.searchBm25("cat cat", 1, 1.2, 0.75).get(0).score(), EPSILON);
        assertEquals(idf * 4.4 / 3.2, index.searchBm25("cat", 1, 1.2, 0).get(0).score(), EPSILON);
        assertTrue(Double.isFinite(index.searchBm25("cat", 1, Double.MAX_VALUE, 1).get(0).score()));
        assertTrue(Double.isFinite(index.searchBm25("cat", 1, Double.MIN_VALUE, 0).get(0).score()));
    }

    @Test
    void topKIsBoundedSortedAndBreaksTiesByDocumentIdForBothScorers() {
        InvertedIndex index = new InvertedIndex(Map.of(
                "z", "same", "b", "same", "a", "same", "c", "same", "other", "different"));
        assertEquals(List.of("a", "b"), ids(index.searchTfIdf("same", 2)));
        assertEquals(List.of("a", "b"), ids(index.searchBm25("same", 2, 1.2, 0.75)));
        assertEquals(List.of("a", "b", "c", "z"), ids(index.searchBm25("same", 99, 1.2, 0.75)));
        assertEquals(List.of(), index.searchTfIdf("same", 0));
        assertEquals(List.of(), index.searchBm25("same", 0, 1.2, 0.75));
    }

    @Test
    void phraseSearchRequiresConsecutivePositionsAndOrderIncludingRepeatedWords() {
        InvertedIndex index = new InvertedIndex(Map.of(
                "01", "the quick brown fox",
                "02", "quick red brown fox",
                "03", "brown quick fox",
                "04", "quick brown quick brown",
                "05", "quick quick brown",
                "06", "quick, brown fox",
                "07", "brown",
                "08", "quick",
                "09", "fox quick",
                "10", ""));

        assertEquals(List.of("01", "04", "05", "06"), index.phraseSearch("QUICK brown"));
        assertEquals(List.of("03", "04"), index.phraseSearch("brown quick"));
        assertEquals(List.of("05"), index.phraseSearch("quick quick brown"));
        assertEquals(List.of("01", "06"), index.phraseSearch("quick brown fox"));
        assertEquals(List.of("01", "02", "03", "04", "05", "06", "08", "09"),
                index.phraseSearch("quick"));
        assertEquals(List.of(), index.phraseSearch("brown missing"));
        assertEquals(List.of(), index.phraseSearch(""));
    }

    @Test
    void emptyDocumentsAndQueriesAreWellDefined() {
        InvertedIndex empty = new InvertedIndex(Map.of());
        assertEquals(0, empty.documentCount());
        assertEquals(0.0, empty.averageDocumentLength(), EPSILON);
        assertEquals(1.0, empty.idf("term"), EPSILON);
        assertEquals(List.of(), empty.searchTfIdf("term", 5));
        assertEquals(List.of(), empty.searchBm25("term", 5, 1.2, 0.75));
        assertEquals(List.of(), empty.phraseSearch("term"));

        InvertedIndex index = new InvertedIndex(Map.of("empty", "", "punctuation", "!!!"));
        assertEquals(0.0, index.averageDocumentLength(), EPSILON);
        assertEquals(List.of(), index.searchTfIdf("", 5));
        assertEquals(List.of(), index.searchBm25("!!!", 5, 1.2, 0.75));
        assertEquals(List.of(), index.searchBm25("term", 5, 1.2, 0.75));
        assertEquals(List.of(), index.phraseSearch("term"));
    }

    @Test
    void snapshotsInputsAndDoesNotExposeMutableCollections() {
        Map<String, String> documents = new HashMap<>();
        documents.put("a", "one one two");
        InvertedIndex index = new InvertedIndex(documents);
        documents.put("a", "changed");
        documents.put("b", "one");

        List<Integer> positions = new ArrayList<>(List.of(0, 2));
        Posting posting = new Posting("a", positions);
        positions.add(4);
        assertEquals(List.of(0, 2), posting.positions());
        assertEquals(List.of(0, 1), index.postings("one").get(0).positions());
        assertEquals(1, index.documentCount());
        assertThrows(UnsupportedOperationException.class, () -> index.documentLengths().put("b", 1));
        assertThrows(UnsupportedOperationException.class, () -> index.postings("one").clear());
        assertThrows(UnsupportedOperationException.class, () -> index.postings("one").get(0).positions().add(3));
        assertThrows(UnsupportedOperationException.class, () -> index.searchTfIdf("one", 1).clear());
        assertThrows(UnsupportedOperationException.class, () -> index.phraseSearch("one").clear());
    }

    @Test
    void rejectsInvalidInputsInsteadOfSilentlyAcceptingThem() {
        assertThrows(NullPointerException.class, () -> new InvertedIndex(null));
        Map<String, String> documents = new HashMap<>();
        documents.put(" ", "text");
        assertThrows(IllegalArgumentException.class, () -> new InvertedIndex(documents));
        documents.clear();
        documents.put("id", null);
        assertThrows(NullPointerException.class, () -> new InvertedIndex(documents));
        assertThrows(IllegalArgumentException.class, () -> new Posting("id", List.of()));
        assertThrows(IllegalArgumentException.class, () -> new Posting("id", List.of(0, 0)));
        assertThrows(IllegalArgumentException.class, () -> new Posting("id", List.of(-1)));
        assertThrows(IllegalArgumentException.class, () -> new SearchResult("id", Double.NaN));

        InvertedIndex index = scoringIndex();
        assertThrows(IllegalArgumentException.class, () -> index.postings("two words"));
        assertThrows(IllegalArgumentException.class, () -> index.idf("!!!"));
        assertThrows(NullPointerException.class, () -> index.phraseSearch(null));
        assertThrows(NullPointerException.class, () -> index.searchTfIdf(null, 1));
        assertThrows(IllegalArgumentException.class, () -> index.searchTfIdf("cat", -1));
        assertThrows(IllegalArgumentException.class, () -> index.searchBm25("cat", -1, 1.2, 0.75));
        assertThrows(IllegalArgumentException.class, () -> index.searchBm25("cat", 1, 0, 0.75));
        assertThrows(IllegalArgumentException.class, () -> index.searchBm25("cat", 1, Double.NaN, 0.75));
        assertThrows(IllegalArgumentException.class, () -> index.searchBm25("cat", 1, 1.2, -0.1));
        assertThrows(IllegalArgumentException.class, () -> index.searchBm25("cat", 1, 1.2, 1.1));
        assertThrows(IllegalArgumentException.class, () -> index.searchBm25("cat", 1, 1.2, Double.NaN));
        assertFalse(index.searchTfIdf("cat", 1).isEmpty());
    }

    private static InvertedIndex scoringIndex() {
        return new InvertedIndex(Map.of("d1", "cat cat dog", "d2", "cat dog", "d3", "dog fish"));
    }

    private static List<String> ids(List<SearchResult> results) {
        return results.stream().map(SearchResult::documentId).toList();
    }
}
