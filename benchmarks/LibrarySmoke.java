import com.retrieval.algorithms.InvertedIndex;
import com.retrieval.algorithms.SearchResult;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class LibrarySmoke {
    private static String decode(String value) {
        return new String(Base64.getDecoder().decode(value), StandardCharsets.UTF_8);
    }

    private static String encode(String value) {
        return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> documents = new LinkedHashMap<>();
        List<String[]> queries = new ArrayList<>();
        try (BufferedReader input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            for (String line; (line = input.readLine()) != null;) {
                String[] fields = line.split("\t", -1);
                if (fields.length != 3 || (!fields[0].equals("D") && !fields[0].equals("Q"))) {
                    throw new IllegalArgumentException("Invalid input record");
                }
                if (fields[0].equals("D")) {
                    if (documents.put(decode(fields[1]), decode(fields[2])) != null) {
                        throw new IllegalArgumentException("Duplicate document ID");
                    }
                } else {
                    queries.add(new String[] {decode(fields[1]), decode(fields[2])});
                }
            }
        }
        long start = System.nanoTime();
        InvertedIndex index = new InvertedIndex(documents);
        System.out.println("I\t" + documents.size() + "\t" + (System.nanoTime() - start));
        for (String pass : List.of("first", "repeat")) {
            for (String[] query : queries) {
                start = System.nanoTime();
                List<SearchResult> results = index.searchBm25(query[1], 100, 1.2, 0.75);
                long elapsed = System.nanoTime() - start;
                StringBuilder ids = new StringBuilder();
                for (SearchResult result : results) {
                    if (!ids.isEmpty()) ids.append(",");
                    ids.append(encode(result.documentId()));
                }
                System.out.println("Q\t" + pass + "\t" + encode(query[0]) + "\t" + elapsed + "\t" + ids);
            }
        }
    }
}
