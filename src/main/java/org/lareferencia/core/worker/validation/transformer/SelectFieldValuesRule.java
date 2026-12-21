package org.lareferencia.core.worker.validation.transformer;

import java.net.URI;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.XOAIXPATHHelper;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta.Documentation;

/** Fill an empty destination from the first source field with usable values. */
@Getter
@Setter
@ValidatorRuleMeta(category = "mapping", documentation = {
    @Documentation(language = "es", name = "Seleccionar valores por prioridad",
            usage = "Separa los campos con comas. Del primer campo con coincidencias, first toma el primer valor, all los valores distintos y unique exige un único valor distinto.",
            example = "Con dc.creator,dc.contributor.author como origen, dark.author como destino y all, se copian los creadores. Si faltan, se usan los autores."),
    @Documentation(language = "en", name = "Select values by priority",
            usage = "Separate fields with commas. For the first matching field, first selects the first value, all selects distinct values and unique requires exactly one distinct value.",
            example = "Set the source to dc.creator,dc.contributor.author, the target to dark.author and selection to all. This copies creators or, if absent, authors."),
    @Documentation(language = "pt", name = "Selecionar valores por prioridade",
            usage = "Separe os campos por vírgulas. No primeiro campo com correspondências, first seleciona o primeiro valor, all os valores distintos e unique exige um único valor distinto.",
            example = "Use dc.creator,dc.contributor.author como origem, dark.author como destino e all para copiar os criadores. Na ausência deles, a regra usa os autores.")
})
public class SelectFieldValuesRule extends AbstractTransformerRule {
    @SchemaProperty(order = 1, required = true)
    private String sourceFieldName;
    @SchemaProperty(order = 2, required = true)
    private String targetFieldName;
    @SchemaProperty(order = 3, choices = {"first", "all", "unique"}, defaultValue = "first")
    private String selection = "first";
    @SchemaProperty(order = 4, defaultValue = "(?s).+")
    private String regexSearch = "(?s).+";
    @SchemaProperty(order = 5, defaultValue = "$0")
    private String regexReplace = "$0";
    @SchemaProperty(order = 6, defaultValue = "false")
    private boolean lowercase;
    @SchemaProperty(order = 7, choices = {"any", "http", "origin"}, defaultValue = "any")
    private String urlFilter = "any";
    @SchemaProperty(order = 8)
    private String tagField;
    @SchemaProperty(order = 9)
    private String tagValue;
    @SchemaProperty(order = 10)
    private String allowedField;

    @Getter(lombok.AccessLevel.NONE) @Setter(lombok.AccessLevel.NONE)
    private transient Pattern pattern = Pattern.compile(regexSearch);

    public void setRegexSearch(String regex) {
        pattern = Pattern.compile(regex);
        regexSearch = regex;
    }

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) {
        if (!metadata.getFieldOcurrences(XOAIXPATHHelper.destinationSelector(targetFieldName)).isEmpty()) return false;
        var allowed = allowedField == null || allowedField.isBlank() ? null : metadata.getFieldOcurrences(allowedField);
        if (allowed != null && allowed.isEmpty()) return false;
        for (String source : sourceFieldName.split(",")) {
            var selected = new LinkedHashSet<String>();
            for (String value : metadata.getFieldOcurrences(source.trim())) {
                var matcher = pattern.matcher(value.trim());
                if (!matcher.matches()) continue;
                // Reuse the full match. A second search could select a shorter prefix.
                var buffer = new StringBuilder();
                matcher.appendReplacement(buffer, regexReplace);
                String result = buffer.toString().trim();
                if (result.isEmpty() || (allowed != null && !allowed.contains(result)) || !accepts(result, snapshot)) continue;
                selected.add(lowercase ? result.toLowerCase(Locale.ROOT) : result);
                if ("first".equals(selection)) break;
            }
            if (selected.isEmpty()) continue;
            // Conflicting values in a higher-priority source must not silently fall through.
            if ("unique".equals(selection) && selected.size() > 1) return false;
            selected.forEach(value -> metadata.addFieldOcurrence(targetFieldName, value));
            if (tagField != null && !tagField.isBlank() && tagValue != null)
                metadata.addFieldOcurrence(tagField, tagValue);
            return true;
        }
        return false;
    }

    private boolean accepts(String value, SnapshotMetadata snapshot) {
        if ("any".equals(urlFilter)) return true;
        try {
            URI uri = URI.create(value);
            if (uri.getHost() == null || !("http".equalsIgnoreCase(uri.getScheme())
                    || "https".equalsIgnoreCase(uri.getScheme()))) return false;
            if ("http".equals(urlFilter)) return true;
            String origin = snapshot == null || snapshot.getNetwork() == null ? null : snapshot.getNetwork().getOriginURL();
            return origin != null && uri.getHost().equalsIgnoreCase(URI.create(origin).getHost());
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }
}
