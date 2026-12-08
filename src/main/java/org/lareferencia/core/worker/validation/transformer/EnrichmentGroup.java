package org.lareferencia.core.worker.validation.transformer;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.SQLiteEnrichmentEdition.Row;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** One candidate per anchor occurrence. All references resolve within the same producer and item. */
public record EnrichmentGroup(
        @SchemaProperty(required = true) String producer,
        @SchemaProperty(required = true) String anchor,
        @SchemaProperty List<Condition> all,
        @SchemaProperty(required = true) List<Output> outputs) {

    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private static final JsonNode MISSING = MissingNode.getInstance();

    @JsonTypeInfo(use = JsonTypeInfo.Id.DEDUCTION)
    @JsonSubTypes({@JsonSubTypes.Type(NumberLiteral.class), @JsonSubTypes.Type(FieldReference.class)})
    public sealed interface Operand permits NumberLiteral, FieldReference {
        void validate();
    }

    public record NumberLiteral(@SchemaProperty(type = "number", required = true) JsonNode literal) implements Operand {
        public void validate() {
            if (literal == null || !literal.isNumber()) throw new IllegalArgumentException("Expected numeric literal");
        }
    }

    public record FieldReference(@SchemaProperty(required = true) String target,
                                @SchemaProperty(defaultValue = "/value", required = true) String pointer) implements Operand {
        public void validate() {
            if (blank(target) || pointer == null || !pointer.matches("(?:/(?:[^~/]|~[01])*)*"))
                throw new IllegalArgumentException("Expected a source field and an RFC 6901 JSON Pointer");
        }
    }

    public record Condition(@SchemaProperty(type = "object", required = true) FieldReference left,
                            @SchemaProperty(defaultValue = "gte", choices = {"gte", "eq"}, required = true) String operator,
                            @SchemaProperty(type = "object", required = true) Operand right) {
        void validate() {
            if (left == null || right == null || !("gte".equals(operator) || "eq".equals(operator)))
                throw new IllegalArgumentException("Expected two operands and operator gte or eq");
            left.validate();
            right.validate();
        }

        boolean matches(JsonNode a, JsonNode b) {
            if (!scalar(a) || !scalar(b)) return false;
            if (a.isNumber() && b.isNumber()) {
                int order = a.decimalValue().compareTo(b.decimalValue());
                return "gte".equals(operator) ? order >= 0 : order == 0;
            }
            return "eq".equals(operator) && a.equals(b);
        }
    }

    public record Output(@SchemaProperty(type = "object", required = true) FieldReference source,
                         @SchemaProperty(required = true) String destination) {}

    private static boolean blank(String text) { return text == null || text.isBlank(); }

    private static boolean scalar(JsonNode node) {
        return node.isValueNode() && !node.isNull() && !node.asText().isBlank()
                && !(node.isDouble() && !Double.isFinite(node.doubleValue()));
    }

    void validate() {
        if (blank(producer) || blank(anchor) || outputs == null || outputs.isEmpty())
            throw new IllegalArgumentException("Expected group producer, anchor and at least one output");
        if (all != null) for (var condition : all) {
            if (condition == null) throw new IllegalArgumentException("Empty enrichment condition");
            condition.validate();
        }
        for (var output : outputs) {
            if (output == null || output.source == null || blank(output.destination)
                    || !output.destination.matches("[\\w-]+(?:\\.[\\w-]+){2}"))
                throw new IllegalArgumentException("Expected output source and qualified XOAI destination");
            output.source.validate();
        }
    }

    boolean apply(List<Row> rows, OAIRecordMetadata metadata) throws IOException {
        var fields = new HashMap<String, List<JsonNode>>();
        for (var row : rows) {
            if (producer.equals(row.producer())) {
                fields.computeIfAbsent(row.target(), ignored -> new ArrayList<>()).add(JSON.readTree(row.content()));
            }
        }
        var shared = new HashMap<FieldReference, JsonNode>();
        boolean changed = false;
        for (var candidate : fields.getOrDefault(anchor, List.of())) {
            var context = new Context(anchor, candidate, fields, shared);
            if (all != null && !all.stream().allMatch(c -> c.matches(context.read(c.left), context.read(c.right)))) continue;
            var values = outputs.stream().map(output -> context.read(output.source)).toList();
            if (!values.stream().allMatch(EnrichmentGroup::scalar)) continue;
            for (int i = 0; i < outputs.size(); i++) {
                String target = outputs.get(i).destination;
                String value = values.get(i).asText();
                if (!metadata.containsFieldValue(target, value)) {
                    metadata.addFieldOcurrence(target, value);
                    changed = true;
                }
            }
        }
        return changed;
    }

    private record Context(String anchor, JsonNode candidate, Map<String, List<JsonNode>> fields,
                           Map<FieldReference, JsonNode> shared) {
        JsonNode read(Operand operand) {
            if (operand instanceof NumberLiteral number) return number.literal;
            var ref = (FieldReference) operand;
            if (anchor.equals(ref.target)) return candidate.at(ref.pointer);
            return shared.computeIfAbsent(ref, this::uniqueValue);
        }

        private JsonNode uniqueValue(FieldReference ref) {
            JsonNode unique = MISSING;
            JsonPointer pointer = JsonPointer.compile(ref.pointer);
            for (var occurrence : fields.getOrDefault(ref.target, List.of())) {
                var value = occurrence.at(pointer);
                if (!scalar(value) || (!unique.isMissingNode() && !unique.equals(value))) return MISSING;
                unique = value;
            }
            return unique;
        }
    }
}
