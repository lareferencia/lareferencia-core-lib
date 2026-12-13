package org.lareferencia.core.worker.validation.validator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.lareferencia.core.worker.validation.RuleConfigurationException;

/** Checks the complete input before any record is read. Javaluator evaluates the resulting tokens. */
record CompiledFieldExpression(String source, List<String> tokens, Map<String, Comparison> comparisons,
        RuleConfigurationException regexError) {
    private static final String NAME = "[^\\s()'=%.:]+";
    private static final String FIELD = NAME + "(?:\\." + NAME + ")*(?::" + NAME + ")?";
    private static final Pattern COMPARISON = Pattern.compile("(" + FIELD + ")(==|=%)'([^']*)'");
    // The last alternative consumes malformed tokens too, so no quote or other character is skipped.
    private static final Pattern TOKEN = Pattern.compile(COMPARISON.pattern() + "|[()]|[^\\s()]+");

    record Comparison(String field, Predicate<String> matches) {}

    static CompiledFieldExpression compile(String source) {
        if (source == null || source.isBlank()) {
            throw new RuleConfigurationException("FIELD_EXPRESSION_REQUIRED", "expression", "Enter a field expression.", Map.of());
        }

        var tokens = new ArrayList<String>();
        var comparisons = new HashMap<String, Comparison>();
        var openings = new ArrayDeque<Integer>();
        RuleConfigurationException firstRegexError = null;
        boolean needsOperand = true;
        Matcher lexer = TOKEN.matcher(source);
        int start = 0;
        while (lexer.find()) {
            start = lexer.start();
            String token = lexer.group();
            tokens.add(token);
            if (needsOperand) {
                if (token.equals("NOT")) continue;
                if (token.equals("(")) {
                    openings.push(start);
                    continue;
                }
                if (lexer.group(1) == null) {
                    throw error("FIELD_EXPRESSION_OPERAND", "Expected a field comparison", source, token, start);
                }
                String value = lexer.group(3);
                Predicate<String> matches;
                try {
                    matches = lexer.group(2).equals("==") ? value::equals : Pattern.compile(value).asMatchPredicate();
                } catch (PatternSyntaxException e) {
                    var invalid = error("FIELD_EXPRESSION_REGEX", "Invalid regular expression", source, token, start);
                    if (firstRegexError == null) firstRegexError = invalid;
                    // A stored rule only evaluates the regex when this field has an occurrence.
                    matches = ignored -> { throw invalid; };
                }
                comparisons.put(token, new Comparison(lexer.group(1), matches));
                needsOperand = false;
            } else if (token.equals(")")) {
                if (openings.isEmpty()) {
                    throw error("FIELD_EXPRESSION_CLOSE", "Unexpected closing parenthesis", source, token, start);
                }
                openings.pop();
            } else if (token.equals("AND") || token.equals("OR")) {
                needsOperand = true;
            } else {
                throw error("FIELD_EXPRESSION_OPERATOR", "Expected AND or OR", source, token, start);
            }
        }
        if (needsOperand) {
            throw error("FIELD_EXPRESSION_INCOMPLETE", "Missing comparison after this fragment",
                    source, tokens.get(tokens.size() - 1), start);
        }
        if (!openings.isEmpty()) {
            throw error("FIELD_EXPRESSION_OPEN", "Missing closing parenthesis", source, "(", openings.peek());
        }
        return new CompiledFieldExpression(source, List.copyOf(tokens), Map.copyOf(comparisons), firstRegexError);
    }

    private static RuleConfigurationException error(String code, String reason, String source,
            String fragment, int start) {
        int position = source.codePointCount(0, start) + 1;
        return new RuleConfigurationException(code, "expression", reason + " at position " + position + ": " + fragment,
                Map.of("fragment", fragment, "position", position));
    }
}
