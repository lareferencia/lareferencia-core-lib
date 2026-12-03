package org.lareferencia.core.worker.validation;

import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.lareferencia.core.worker.validation.transformer.FieldContentNormalizeRule;
import org.lareferencia.core.worker.validation.transformer.ImportEnrichments;
import org.lareferencia.core.worker.validation.transformer.RemoveDuplicateOccurrencesRuleXPath;
import org.lareferencia.core.worker.validation.transformer.RemoveEmptyOccurrencesRuleXPath;
import org.lareferencia.core.worker.validation.validator.ContentLengthValidatorRuleXPath;
import org.lareferencia.core.worker.validation.validator.RegexContentValidatorRuleXPath;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Resolve historical rule names and packages in type discriminators only. */
public final class RuleTypeAliases {
    private static final String LEGACY = "org.lareferencia.backend.validation.";
    private static final String CURRENT = "org.lareferencia.core.worker.validation.";
    private static final Map<String, Class<?>> RENAMED_CLASSES = Map.of(
            CURRENT + "transformer.SQLiteEnrichmentRule", ImportEnrichments.class,
            CURRENT + "validator.ContentLengthValidatorRuleV5", ContentLengthValidatorRuleXPath.class,
            CURRENT + "validator.RegexContentValidatorRuleV5", RegexContentValidatorRuleXPath.class,
            CURRENT + "transformer.RemoveDuplicateOccurrencesRuleV5", RemoveDuplicateOccurrencesRuleXPath.class,
            CURRENT + "transformer.RemoveEmptyOccurrencesRuleV5", RemoveEmptyOccurrencesRuleXPath.class);
    private static final Map<String, String> RENAMED_IDS = RENAMED_CLASSES.entrySet().stream().collect(Collectors.toUnmodifiableMap(
            entry -> typeId(kind(entry.getValue()), entry.getKey()),
            entry -> typeId(kind(entry.getValue()), entry.getValue().getName())));
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private RuleTypeAliases() {}

    private static String kind(Class<?> type) {
        return IValidatorRule.class.isAssignableFrom(type) ? "validator" : "transformer";
    }

    public static String typeId(String kind, String className) {
        String simpleName = className.substring(className.lastIndexOf('.') + 1);
        return kind + "--" + simpleName.replaceAll("([a-z])([A-Z])", "$1-$2").toLowerCase(Locale.ROOT);
    }

    public static String canonicalTypeId(String typeId) {
        return typeId == null ? null : RENAMED_IDS.getOrDefault(typeId, typeId);
    }

    public static String canonicalName(String name) {
        if (name == null) return null;
        Class<?> renamed = RENAMED_CLASSES.get(name);
        if (renamed != null) return renamed.getName();
        if (!(name.startsWith(LEGACY + "validator.")
                || name.startsWith(LEGACY + "transformer."))) return name;
        String candidate = CURRENT + name.substring(LEGACY.length());
        try {
            Class<?> type = Class.forName(candidate, false, RuleTypeAliases.class.getClassLoader());
            if (IValidatorRule.class.isAssignableFrom(type) || ITransformerRule.class.isAssignableFrom(type)) {
                return candidate;
            }
        } catch (ClassNotFoundException ignored) {
            // Extensions with their own type name continue through normal resolution.
        }
        return name;
    }

    public static String resolve(String json) throws JsonProcessingException {
        if (json == null) return null;
        JsonNode root = MAPPER.readTree(json);
        return normalize(root) ? MAPPER.writeValueAsString(root) : json;
    }

    private static boolean normalize(JsonNode node) {
        boolean changed = false;
        if (node instanceof ObjectNode object && object.path("@class").isTextual()) {
            String name = object.get("@class").textValue();
            String canonical = canonicalName(name);
            if (!name.equals(canonical)) {
                object.put("@class", canonical);
                changed = true;
            }
        }
        // validationRule is the nested polymorphic property of FieldContentNormalizeRule.
        // Dictionary entries and other administrator-provided objects contain literal data.
        if (FieldContentNormalizeRule.class.getName()
                .equals(node.path("@class").asText()) && node.path("validationRule").isObject()) {
            changed |= normalize(node.get("validationRule"));
        }
        return changed;
    }
}
