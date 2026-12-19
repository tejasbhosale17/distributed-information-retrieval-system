# Educational retrieval algorithms

This Java 21 plain-jar library is an in-memory, immutable snapshot for learning
information retrieval. It does not call OpenSearch or Spring and does not
implement the search service. It has no runtime dependencies.

## Run

From the repository root, with Java 21 and the Maven wrapper:

```powershell
.\mvnw.cmd -B -ntp -f libraries\retrieval-algorithms\pom.xml test
```

Or use `mvn -B -ntp -f libraries\retrieval-algorithms\pom.xml test` with Maven
installed. A normal Maven `package` produces the standalone jar.

```java
import com.retrieval.algorithms.InvertedIndex;
import java.util.Map;

var index = new InvertedIndex(Map.of(
        "doc-1", "The quick brown fox",
        "doc-2", "A quick fox"));
var ranked = index.searchBm25("quick fox", 10, 1.2, 0.75);
var cosine = index.searchTfIdf("quick fox", 10);
var phrases = index.phraseSearch("quick brown"); // ["doc-1"]
```

## Analysis and index

Text is lowercased with `Locale.ROOT`, then maximal runs of Unicode letters
and numbers (`\p{L}` and `\p{N}`) become tokens. Everything else is a
separator: `it's` becomes `it`, `s`; underscores, punctuation and combining
marks split tokens. There is no Unicode normalization, accent folding,
stemming, stop-word removal, synonym expansion, or language-specific
segmentation. Document and query analysis are identical. In particular,
punctuation does not prevent phrase adjacency. Positions are zero-based token
offsets, not character offsets.

Construct the index from document ID to text. IDs must be nonblank and IDs,
texts and queries must be non-null; empty text is valid. The snapshot does not
retain the input map. Document lengths count tokens; empty documents count in
the corpus size and average length. Postings are ordered by Java's natural
string order of document IDs, contain strictly increasing immutable positions,
and report term frequency as the position count. `postings` and `idf` accept
exactly one analyzed token, including for absent terms.

Phrase search returns each matching ID once in natural ID order, requiring
adjacent tokens in the given order; repeated terms are supported. An empty
analyzed phrase has no matches.

## Ranking

Let `N` be the number of documents, `df(t)` the number containing term `t`,
`tf(t,d)` its occurrence count, `len(d)` the token count, and `avgdl` the
average length including empty documents. Natural logarithms are used.

* **TF-IDF cosine:** `idf(t) = ln((N+1)/(df(t)+1)) + 1`.
  Document and query weights are `tf * idf`. Score is their dot product
  divided by the product of their L2 norms. Each norm includes all terms in
  its own vector, including absent query terms. Repeating a query term changes
  its query weight.
* **BM25:** `idf(t) = ln(1 + (N-df(t)+0.5)/(df(t)+0.5))`. Score is the
  sum over unique query terms of
  `qtf(t) * idf(t) * tf(t,d)*(k1+1) /
  (tf(t,d) + k1*(1-b+b*len(d)/avgdl))`.
  `k1` must be finite and positive; `b` must be finite in `[0,1]`.
  `qtf` is the query term count; there is no query saturation.

Only documents containing at least one query term are returned. Empty or
all-unknown queries, an empty index, and a zero-token corpus return no hits.
`k` must be nonnegative; zero returns no hits. A bounded priority queue keeps
at most `k` scored candidates, ordered in the result by descending score and
then ascending document ID for exact ties. Scores and results are deterministic
for a fixed snapshot and query.

## Limits

The entire index and query accumulators reside in memory; building a new
snapshot is required to add, change, or delete documents. This is not a
distributed index, and it has no persistence, filtering, highlighting,
pagination, or resource limits. Phrase queries have exact token adjacency only
(no slop). OpenSearch uses its own analyzers, length normalization and scoring
details; no equivalence or comparison against OpenSearch is claimed here.
The Phase 4 search API and OpenSearch comparison remain separate work.
