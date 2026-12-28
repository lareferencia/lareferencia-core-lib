package org.lareferencia.core.worker.validation.transformer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.*;
import org.lareferencia.core.worker.validation.*;
import java.util.*;
import java.nio.file.Path;
import org.lareferencia.core.util.PathUtils;

@ValidatorRuleMeta(
        category = "enrichment",
        editorTemplate = "enrichment-field-rows",
        editorSuggestions = "enrichment-sqlite",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Seleccioná el productor, el campo publicado y el destino XOAI. Cada ocurrencia con value se importa con todas sus propiedades escalares. La condición se evalúa por ocurrencia y la búsqueda se hace por ID de catálogo.",
                    example = "Con probability ≥ 0,40, cada ODS que supera o iguala el umbral conserva su código y su puntaje en el mismo elemento XOAI."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select a producer, published field and XOAI destination. Each occurrence with a value includes all its scalar properties. Conditions apply per occurrence. Records are matched by catalog ID.",
                    example = "With probability ≥ 0.40, each qualifying SDG keeps its code and score in the same XOAI element."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Selecione o produtor, o campo publicado e o destino XOAI. Cada ocorrência com value inclui todas as suas propriedades escalares. A condição é avaliada por ocorrência e a busca usa o ID de catálogo.",
                    example = "Com probability ≥ 0,40, cada ODS que atinge o limite mantém o código e a pontuação no mesmo elemento XOAI.")
        })
public class ImportEnrichments extends AbstractTransformerRule {
    private static final ObjectMapper JSON = new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    @Getter @Setter @SchemaProperty(order = 1, required = true) private String filename;
    @Getter @Setter @SchemaProperty(order = 2, required = true) private List<EnrichmentField> fields = new ArrayList<>();
    private transient SQLiteEnrichmentEdition edition;
    private transient List<Decision> previewDecisions;
    public List<Decision> previewDecisions() { return previewDecisions; }

    public record Check(String property, String operator, JsonNode expected, JsonNode observed, boolean passed) {}
    public record Decision(String anchor, String value, List<String> destinations, List<Check> checks, String outcome) {}

    public record Condition(@SchemaProperty(required = true) String property,
                            @SchemaProperty(required = true, choices = {"gte", "eq"}) String operator,
                            @SchemaProperty(type = "number", required = true) JsonNode threshold) {
        void validate() {
            if (blank(property) || !("gte".equals(operator) || "eq".equals(operator))
                    || threshold == null || !threshold.isNumber())
                throw new IllegalArgumentException("Expected a numeric field condition");
        }

        boolean matches(JsonNode observed) {
            if (!observed.isNumber()) return false;
            int order = observed.decimalValue().compareTo(threshold.decimalValue());
            return "gte".equals(operator) ? order >= 0 : order == 0;
        }
    }

    @Getter @Setter
    public static class EnrichmentField {
        @SchemaProperty(order = 1, required = true) private String producer;
        @SchemaProperty(order = 2, required = true) private String source;
        @SchemaProperty(order = 3) private String destination;
        @SchemaProperty(order = 4, type = "object") private Condition condition;
        String target() { return blank(destination) ? source : destination; }
    }

    private static boolean blank(String text) { return text == null || text.isBlank(); }

    /** Reject obsolete keys by presence, including empty arrays and mixed-format rules. */
    public static void rejectLegacyProperties(JsonNode configuration, String profileName, String ruleName) {
        var obsolete = new ArrayList<String>();
        for (String key : List.of("mappings", "groups")) {
            if (configuration.has(key)) obsolete.add(key);
        }
        for (var field : configuration.path("fields")) {
            if (field.has("property")) {
                obsolete.add("fields[].property");
                break;
            }
        }
        if (obsolete.isEmpty()) return;
        String profile = blank(profileName) ? "(unnamed draft)" : profileName;
        String rule = blank(ruleName) ? "ImportEnrichments" : ruleName;
        String keys = String.join(", ", obsolete);
        throw new RuleConfigurationException("ENRICHMENT_LEGACY_FORMAT", "fields",
                "Profile '" + profile + "', rule '" + rule + "' (ImportEnrichments) contains obsolete " + keys
                        + ". Use fields with one entry per producer and source, without a property selector.",
                Map.of("profile", profile, "rule", rule, "keys", keys));
    }

    @Override
    public void validateConfiguration() {
        if (blank(filename) || !filename.matches("[^/\\\\]+") || filename.equals(".") || filename.equals(".."))
            throw new IllegalArgumentException("Expected a simple SQLite filename");
        if (fields == null || fields.isEmpty()) throw new IllegalArgumentException("Expected at least one field");
        for (var field : fields) {
            if (field == null || blank(field.producer) || blank(field.source)
                    || !field.target().matches("[\\w-]+(?:\\.[\\w-]+){2}"))
                throw new IllegalArgumentException("Expected producer, source and qualified XOAI destination");
            if (field.condition != null) field.condition.validate();
        }
    }

    @Override
    public void preview(Path store, SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) throws Exception {
        String network = snapshot.getNetwork().getAcronym();
        Path file = store.resolve(PathUtils.sanitizeNetworkAcronym(network)).resolve("enrichments").resolve(filename);
        try (var previewEdition = new SQLiteEnrichmentEdition(file, network)) {
            previewDecisions = new ArrayList<>();
            bind(previewEdition);
            transform(snapshot, record, metadata);
        } finally {
            bind(null);
        }
    }

    public void bind(SQLiteEnrichmentEdition edition) { this.edition = edition; }

    // A linked map puts the primary value first, regardless of the producer's JSON key order.
    private static Map<String, String> scalarFields(JsonNode content) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("value", content.get("value").asText());
        content.fields().forEachRemaining(entry -> {
            JsonNode scalar = entry.getValue();
            if (scalar.isNumber() || scalar.isTextual() || scalar.isBoolean())
                fields.put(entry.getKey(), scalar.asText());
        });
        return fields;
    }

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) throws ValidationException {
        if (edition == null) throw new ValidationException("Enrichment rule has not been initialized");
        boolean changed = false;
        try {
            var rows = edition.read(record.getId());
            for (var field : fields) {
                boolean found = false;
                for (var row : rows) {
                    if (!field.source.equals(row.target()) || !field.producer.equals(row.producer())) continue;
                    found = true;
                    JsonNode content = JSON.readTree(row.content());
                    var condition = field.condition;
                    JsonNode observed = condition == null ? null : content.path(condition.property());
                    boolean passed = condition == null || condition.matches(observed);
                    JsonNode value = content.path("value");
                    String outcome;
                    if (!passed) outcome = "filtered";
                    else if (!value.isValueNode() || value.isNull() || value.asText().isBlank()) outcome = "missing";
                    else if (metadata.addStructuredOccurrence(field.target(), scalarFields(content))) {
                        changed = true;
                        outcome = "added";
                    } else outcome = "present";
                    if (previewDecisions != null && condition != null) {
                        var check = new Check(field.source + "/" + condition.property, condition.operator, condition.threshold, observed, passed);
                        previewDecisions.add(new Decision(field.source, value.asText(null), List.of(field.target()), List.of(check), outcome));
                    }
                }
                if (!found && field.condition != null && previewDecisions != null)
                    previewDecisions.add(new Decision(field.source, null, List.of(field.target()), List.of(), "missing"));
            }
            return changed;
        } catch (Exception e) { throw new ValidationException("Reading " + filename + " for " + record.getId(), e); }
    }
}
