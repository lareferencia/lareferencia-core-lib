package org.lareferencia.core.metadata;

import java.util.HashMap;
import java.util.Map;
import org.lareferencia.core.worker.validation.xpath.XPathEvaluator;
import org.lareferencia.core.worker.validation.xpath.XPathRuleException;

/** Source overrides keyed by historical storage format. Older API and XLSX clients used profile attributes. */
public final class ResourceLinkSelectors {
    public static final Map<String, String> DEFAULT_FIELDS = Map.of(
            "xoai", "dc.identifier.*", "xoai_openaire", "datacite.identifier");

    private ResourceLinkSelectors() {}

    /** A supplied map replaces the overrides. Legacy attributes update only the formats they include. */
    public static Map<String, String> forUpdate(Map<String, String> previous, Map<String, ?> supplied,
            Map<String, ?> attributes) {
        var result = new HashMap<String, String>();
        if (supplied != null) {
            supplied.forEach((format, value) -> apply(result, format, value));
        } else {
            if (previous != null) result.putAll(previous);
            if (attributes != null) {
                for (String format : DEFAULT_FIELDS.keySet()) {
                    String key = "resource_link_xpath_" + format;
                    if (attributes.containsKey(key)) apply(result, format, attributes.get(key));
                }
            }
        }
        return result;
    }

    public static Map<String, Object> profileAttributes(Map<String, Object> attributes) {
        var result = new HashMap<String, Object>();
        if (attributes != null) result.putAll(attributes);
        DEFAULT_FIELDS.keySet().forEach(format -> result.remove("resource_link_xpath_" + format));
        return result;
    }

    private static void apply(Map<String, String> result, String format, Object value) {
        if (!DEFAULT_FIELDS.containsKey(format)) throw new IllegalArgumentException("Unsupported storage format: " + format);
        if (value == null || value instanceof String text && text.isBlank()) {
            result.remove(format);
            return;
        }
        if (!(value instanceof String text)) throw new IllegalArgumentException("Expected an XPath string for " + format);
        try {
            new XPathEvaluator(Map.of()).nodeSelection(text, format);
        } catch (XPathRuleException e) {
            throw new IllegalArgumentException("Expected an XPath selecting XML nodes for " + format, e);
        }
        result.put(format, text.strip());
    }
}
