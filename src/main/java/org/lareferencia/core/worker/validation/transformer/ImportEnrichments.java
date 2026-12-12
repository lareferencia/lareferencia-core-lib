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
                    usage = "Seleccioná la edición SQLite de enriquecimientos publicada para la red. En cada correspondencia indicá el productor, el campo publicado y la propiedad que se leerá. Podés indicar un destino XOAI. Se buscan las filas por ID de catálogo.",
                    example = "Para importar una clasificación, asigná la propiedad value del origen dc.subject.ford al destino dc.subject.ford. Si la edición devuelve Engenharia y ese valor ya existe, se conserva sin duplicarlo."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select the network’s published SQLite enrichment edition. For each mapping, enter the producer, published field and property to read. You can specify an XOAI destination. Rows are looked up by catalog ID.",
                    example = "To import a classification, map the value property of source dc.subject.ford to destination dc.subject.ford. If the edition returns Engenharia and that value is present, it is retained without duplication."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Selecione a edição SQLite de enriquecimentos publicada para a rede. Em cada correspondência, indique o produtor, o campo publicado e a propriedade a ler. Pode indicar um destino XOAI. A regra procura os enriquecimentos pelo ID de catálogo.",
                    example = "Para importar uma classificação, associe a propriedade value da origem dc.subject.ford ao destino dc.subject.ford. Se a edição devolver Engenharia e o valor já existir, conserva-se sem duplicação.")
        })
public class ImportEnrichments extends AbstractTransformerRule {
    private static final ObjectMapper JSON = new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    @Getter @Setter @SchemaProperty(order = 1, required = true) private String filename;
    @Getter @Setter @SchemaProperty(order = 2, required = true) private List<EnrichmentField> fields = new ArrayList<>();
    private transient SQLiteEnrichmentEdition edition;
    private transient List<Decision> previewDecisions;
    public List<Decision> previewDecisions() { return previewDecisions; }

    public record Check(String property, String operator, JsonNode expected, JsonNode observed, boolean passed) {}
    public record Decision(String anchor, List<String> destinations, List<Check> checks, String outcome) {}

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
        @SchemaProperty(order = 3, defaultValue = "value") private String property;
        @SchemaProperty(order = 4) private String destination;
        @SchemaProperty(order = 5, type = "object") private Condition condition;
        String target() { return blank(destination) ? source : destination; }
    }

    private static boolean blank(String text) { return text == null || text.isBlank(); }

    /** Reject obsolete keys by presence, including empty arrays and mixed-format rules. */
    public static void rejectLegacyProperties(JsonNode configuration, String profileName, String ruleName) {
        var obsolete = new ArrayList<String>();
        for (String key : List.of("mappings", "groups")) {
            if (configuration.has(key)) obsolete.add(key);
        }
        if (obsolete.isEmpty()) return;
        String profile = blank(profileName) ? "(unnamed draft)" : profileName;
        String rule = blank(ruleName) ? "ImportEnrichments" : ruleName;
        String keys = String.join(", ", obsolete);
        throw new RuleConfigurationException("ENRICHMENT_LEGACY_FORMAT", "fields",
                "Profile '" + profile + "', rule '" + rule + "' (ImportEnrichments) contains obsolete " + keys
                        + ". Replace it with fields and specify a producer for each entry.",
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
                    JsonNode value = content.path(blank(field.property) ? "value" : field.property);
                    String outcome;
                    if (!passed) outcome = "filtered";
                    else if (!value.isValueNode() || value.isNull() || value.asText().isBlank()) outcome = "missing";
                    else if (metadata.containsFieldValue(field.target(), value.asText())) outcome = "present";
                    else {
                        metadata.addFieldOcurrence(field.target(), value.asText());
                        changed = true;
                        outcome = "added";
                    }
                    if (previewDecisions != null && condition != null) {
                        var check = new Check(field.source + "/" + condition.property, condition.operator, condition.threshold, observed, passed);
                        previewDecisions.add(new Decision(field.source, List.of(field.target()), List.of(check), outcome));
                    }
                }
                if (!found && field.condition != null && previewDecisions != null)
                    previewDecisions.add(new Decision(field.source, List.of(field.target()), List.of(), "missing"));
            }
            return changed;
        } catch (Exception e) { throw new ValidationException("Reading " + filename + " for " + record.getId(), e); }
    }
}
