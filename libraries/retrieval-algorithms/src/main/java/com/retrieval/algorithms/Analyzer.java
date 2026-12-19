package com.retrieval.algorithms;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** A deliberately small, language-independent analyzer. */
public final class Analyzer {
    private static final Pattern TOKEN = Pattern.compile("[\\p{L}\\p{N}]+");

    private Analyzer() {
    }

    public static List<String> tokenize(String text) {
        Objects.requireNonNull(text, "text");
        Matcher matcher = TOKEN.matcher(text.toLowerCase(Locale.ROOT));
        List<String> tokens = new ArrayList<>();
        while (matcher.find()) {
            tokens.add(matcher.group());
        }
        return List.copyOf(tokens);
    }
}
