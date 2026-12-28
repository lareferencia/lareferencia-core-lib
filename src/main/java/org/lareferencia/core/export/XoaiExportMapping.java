package org.lareferencia.core.export;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import javax.xml.xpath.*;
import org.w3c.dom.*;

/** Versioned, strict XOAI projection. Instances are immutable and reusable. */
public final class XoaiExportMapping {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final JsonNode specification;

    private final List<String> filterExpressions;

    public XoaiExportMapping(JsonNode specification) {
        this.specification = specification.deepCopy();
        allowed(specification, Set.of("specVersion", "name", "version", "inputSchema", "fields", "recordFilter"));
        if (!specification.path("specVersion").isIntegralNumber() || !specification.path("specVersion").bigIntegerValue().equals(BigInteger.ONE)
                || !specification.path("inputSchema").asText().equals("xoai"))
            throw new IllegalArgumentException("Expected specVersion=1 and inputSchema=xoai");
        for (String key : List.of("name", "version"))
            if (!specification.path(key).isTextual() || specification.path(key).asText().isBlank())
                throw new IllegalArgumentException("Missing " + key);
        if (specification.has("recordFilter")) {
            JsonNode filter = specification.get("recordFilter");
            allowed(filter, Set.of("select", "startsWithAny"));
            JsonNode selectors = filter.path("select");
            if (!selectors.isArray() || selectors.isEmpty())
                throw new IllegalArgumentException("recordFilter.select requires a non-empty array");
            filterExpressions = expressions(selectors, false);
            JsonNode prefixes = filter.path("startsWithAny");
            if (!prefixes.isArray() || prefixes.isEmpty())
                throw new IllegalArgumentException("startsWithAny requires a non-empty array");
            for (JsonNode prefix : prefixes)
                if (!prefix.isTextual() || prefix.textValue().isBlank())
                    throw new IllegalArgumentException("startsWithAny entries must be non-blank strings");
        } else {
            filterExpressions = List.of();
        }
        validateFields(specification.path("fields"));
    }

    public JsonNode specification() { return specification.deepCopy(); }

    public ObjectNode project(String xml) throws Exception {
        return project(ExportXml.parse(xml));
    }

    public ObjectNode project(Document document) throws Exception {
        return fields(xoaiRoot(document), specification.get("fields"));
    }

    Optional<ObjectNode> projectIfSelected(Document document) throws Exception {
        Element root = xoaiRoot(document);
        if (!filterExpressions.isEmpty() && !matchesFilter(root)) return Optional.empty();
        return Optional.of(fields(root, specification.get("fields")));
    }

    private boolean matchesFilter(Element root) throws XPathExpressionException {
        XPath xpath = XPathFactory.newInstance().newXPath();
        for (Node node : select(xpath, root, filterExpressions)) {
            String text = node.getTextContent().strip();
            for (JsonNode prefix : specification.get("recordFilter").get("startsWithAny"))
                if (text.startsWith(prefix.textValue())) return true;
        }
        return false;
    }

    private static Element xoaiRoot(Document document) {
        Element root = document.getDocumentElement();
        if (!"metadata".equals(root.getLocalName())) throw new IllegalArgumentException("Expected XOAI metadata root");
        String namespace = root.getNamespaceURI();
        if (namespace != null && !namespace.isEmpty() && !namespace.equals("http://www.lyncode.com/xoai"))
            throw new IllegalArgumentException("Unsupported XOAI namespace: " + namespace);
        return root;
    }

    private static void allowed(JsonNode node, Set<String> keys) {
        if (!node.isObject()) throw new IllegalArgumentException("Expected object");
        node.fieldNames().forEachRemaining(k -> { if (!keys.contains(k)) throw new IllegalArgumentException("Unknown property: " + k); });
    }

    private static void validateFields(JsonNode fields) {
        if (!fields.isObject()) throw new IllegalArgumentException("fields must be an object");
        fields.elements().forEachRemaining(rule -> {
            if (rule.has("forEach")) {
                allowed(rule, Set.of("forEach", "excludeElements", "fields", "occurrenceStart", "includeContext"));
                expressions(rule.get("forEach"), true);
                if (rule.has("excludeElements")) expressions(rule.get("excludeElements"), true);
                validateFields(rule.path("fields"));
                if (rule.has("includeContext")) {
                    JsonNode context = rule.get("includeContext");
                    if (!context.isArray()) throw new IllegalArgumentException("includeContext must be an array");
                    Set<String> seen = new HashSet<>();
                    for (JsonNode key : context) {
                        if (!key.isTextual() || !Set.of("schema", "qualifier", "path").contains(key.asText()) || !seen.add(key.asText()))
                            throw new IllegalArgumentException("Invalid or duplicate includeContext property");
                        if (rule.path("fields").has(key.asText())) throw new IllegalArgumentException("Context field collision: " + key.asText());
                    }
                }
                if (rule.has("occurrenceStart")) {
                    if (!rule.get("occurrenceStart").isTextual() || !rule.get("occurrenceStart").asText().matches("[A-Za-z_][A-Za-z0-9_-]*"))
                        throw new IllegalArgumentException("occurrenceStart must be a field name");
                    rule.path("fields").elements().forEachRemaining(field -> {
                        JsonNode selector = field.path("select");
                        Iterable<JsonNode> paths = selector.isArray() ? selector : List.of(selector);
                        for (JsonNode path : paths) {
                            if (!path.asText().startsWith(":"))
                                throw new IllegalArgumentException("occurrenceStart requires direct :field selectors");
                        }
                    });
                }
            } else {
                allowed(rule, Set.of("select", "type", "many", "normalize", "unique", "maxLength", "excludePrefixes", "prefixDelimiters"));
                expressions(rule.path("select"), false);
                if (!Set.of("string", "integer", "boolean").contains(rule.path("type").asText()))
                    throw new IllegalArgumentException("Unsupported type");
                for (String key : List.of("many", "unique"))
                    if (rule.has(key) && !rule.get(key).isBoolean()) throw new IllegalArgumentException(key + " must be boolean");
                if (rule.has("maxLength") && (!rule.get("maxLength").canConvertToInt() || rule.get("maxLength").asInt() < 0))
                    throw new IllegalArgumentException("maxLength must be a non-negative integer");
                if (rule.has("maxLength") && !rule.path("type").asText().equals("string"))
                    throw new IllegalArgumentException("maxLength is only supported for string fields");
                if (rule.has("excludePrefixes")) {
                    JsonNode prefixes = rule.get("excludePrefixes");
                    if (!rule.path("type").asText().equals("string") || !prefixes.isArray() || prefixes.isEmpty())
                        throw new IllegalArgumentException("excludePrefixes requires a string field and a non-empty array");
                    for (JsonNode prefix : prefixes)
                        if (!prefix.isTextual() || prefix.textValue().isBlank())
                            throw new IllegalArgumentException("excludePrefixes entries must be non-blank strings");
                }
                if (rule.has("prefixDelimiters") && (!rule.has("excludePrefixes")
                        || !rule.get("prefixDelimiters").isTextual() || rule.get("prefixDelimiters").textValue().isEmpty()))
                    throw new IllegalArgumentException("prefixDelimiters requires excludePrefixes and a non-empty delimiter string");
                if (rule.has("normalize")) {
                    if (!rule.get("normalize").isArray()) throw new IllegalArgumentException("normalize must be array");
                    rule.get("normalize").forEach(n -> { if (!n.isTextual() || !n.asText().equals("trim")) throw new IllegalArgumentException("Unknown normalization"); });
                }
            }
        });
    }

    private static List<String> expressions(JsonNode selector, boolean elements) {
        if (!selector.isArray()) return List.of(expression(selector, elements));
        if (selector.isEmpty()) throw new IllegalArgumentException("Selector arrays cannot be empty");
        List<String> paths = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (JsonNode item : selector) {
            String path = expression(item, elements);
            if (!seen.add(path)) throw new IllegalArgumentException("Duplicate selector");
            paths.add(path);
        }
        return paths;
    }

    /** Evaluate each path separately to stay within JAXP's per-expression limit. */
    private static List<Node> select(XPath xpath, Node context, List<String> paths) throws XPathExpressionException {
        List<Node> nodes = new ArrayList<>();
        for (String path : paths) {
            NodeList matches = (NodeList) xpath.evaluate(path, context, XPathConstants.NODESET);
            for (int i = 0; i < matches.getLength(); i++) nodes.add(matches.item(i));
        }
        if (paths.size() == 1) return nodes;
        List<Node> unique = new ArrayList<>(new LinkedHashSet<>(nodes));
        unique.sort((left, right) -> {
            if (left.isSameNode(right)) return 0;
            return (left.compareDocumentPosition(right) & Node.DOCUMENT_POSITION_FOLLOWING) != 0 ? -1 : 1;
        });
        return unique;
    }

    private static final Set<String> LANGUAGE_CODES = languageCodes();
    private static final Set<String> COUNTRIES = Set.of(Locale.getISOCountries());

    private static Set<String> languageCodes() {
        Set<String> codes = new HashSet<>();
        for (String code : Locale.getISOLanguages()) {
            codes.add(code);
            codes.add(Locale.forLanguageTag(code).getISO3Language());
        }
        return Set.copyOf(codes);
    }

    // A flat DC record can use the third segment for a qualifier, even a short one.
    private static boolean recognizableLanguage(String segment) {
        String[] parts = segment.toLowerCase(Locale.ROOT).split("[-_]", -1);
        if (!LANGUAGE_CODES.contains(parts[0])) return false;
        if (parts.length == 1) return !Set.of("id", "iso", "uri", "doi").contains(parts[0]);
        return parts.length == 2 && COUNTRIES.contains(parts[1].toUpperCase(Locale.ROOT));
    }

    private static boolean hasLanguageField(Node element) {
        for (Node child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (child instanceof Element field && "field".equals(field.getLocalName())
                    && "language".equals(field.getAttribute("name"))) return true;
        }
        return false;
    }

    private static ObjectNode projectGroup(Node group, Node element, JsonNode rule) throws Exception {
        List<String> path = new ArrayList<>();
        for (Node node = element; node instanceof Element e && "element".equals(e.getLocalName()); node = node.getParentNode())
            path.add(0, e.getAttribute("name"));

        // DSpace nests values under dc.element[.qualifier].language. Older records
        // supply a sibling language field instead. Keep the physical path for provenance.
        int end = path.size();
        if ((end == 3 || end == 4) && "dc".equals(path.get(0)) && !hasLanguageField(element)) {
            String language = path.get(end - 1);
            if (end == 4 || recognizableLanguage(language) || "*".equals(language)) {
                end--;
                if (!Set.of("none", "*", "").contains(language)) {
                    // Occurrences are already detached. Never modify the source document.
                    if (group == element) group = element.cloneNode(true);
                    Element field = group.getOwnerDocument().createElementNS(element.getNamespaceURI(), "field");
                    field.setAttribute("name", "language");
                    field.setTextContent(language);
                    group.appendChild(field);
                }
            }
        }
        ObjectNode result = fields(group, rule.get("fields"));
        for (JsonNode key : rule.path("includeContext")) {
            switch (key.asText()) {
                case "schema":
                    if (!path.isEmpty()) result.put("schema", path.get(0));
                    break;
                case "path": result.put("path", String.join(".", path)); break;
                case "qualifier":
                    if (end > 2) {
                        String qualifier = String.join(".", path.subList(2, end));
                        if (!qualifier.equals("none")) result.put("qualifier", qualifier);
                    }
                    break;
                default: throw new IllegalArgumentException("Unknown context property");
            }
        }
        return result;
    }

    private static String expression(JsonNode selector, boolean elements) {
        if (selector == null || !selector.isTextual()) throw new IllegalArgumentException("Selector must be string");
        String value = selector.asText();
        if (!value.matches("(?:[A-Za-z_][A-Za-z0-9_-]*|\\*)(?:\\.(?:[A-Za-z_][A-Za-z0-9_-]*|\\*))*(:[A-Za-z_][A-Za-z0-9_-]*)?|:[A-Za-z_][A-Za-z0-9_-]*"))
            throw new IllegalArgumentException("Invalid selector: " + value);
        String[] parts = value.split(":", -1);
        if (elements && parts.length > 1) throw new IllegalArgumentException("forEach selects elements");
        StringBuilder xpath = new StringBuilder(".");
        if (!parts[0].isEmpty()) for (String part : parts[0].split("\\."))
            xpath.append(part.equals("*") ? "//*[local-name()='element']" : "/*[local-name()='element' and @name='" + part + "']");
        if (!elements) {
            String field = parts.length > 1 ? parts[1] : "value";
            xpath.append("/*[local-name()='field' and (").append("@name='").append(field).append("'");
            if (field.equals("value")) xpath.append(" or not(@name)");
            xpath.append(")]");
        }
        return xpath.toString();
    }

    private static ObjectNode fields(Node context, JsonNode definitions) throws Exception {
        ObjectNode result = JSON.createObjectNode();
        XPath xpath = XPathFactory.newInstance().newXPath();
        Iterator<Map.Entry<String, JsonNode>> iterator = definitions.fields();
        while (iterator.hasNext()) {
            Map.Entry<String, JsonNode> entry = iterator.next();
            JsonNode rule = entry.getValue();
            boolean grouped = rule.has("forEach");
            List<Node> nodes = select(xpath, context, expressions(rule.get(grouped ? "forEach" : "select"), grouped));
            Set<Node> excluded = rule.has("excludeElements")
                    ? new HashSet<>(select(xpath, context, expressions(rule.get("excludeElements"), true)))
                    : Set.of();
            ArrayNode values = JSON.createArrayNode();
            Set<JsonNode> seen = new HashSet<>();
            String occurrenceStart = rule.path("occurrenceStart").textValue();
            boolean valueOnly = "value".equals(occurrenceStart) && selectsOnlyValue(rule.get("fields"));
            for (Node node : nodes) {
                if (excluded.contains(node)) continue;
                JsonNode value;
                if (grouped && rule.has("occurrenceStart")) {
                    for (Node occurrence : occurrences(node, occurrenceStart, valueOnly))
                        values.add(projectGroup(occurrence, node, rule));
                    continue;
                }
                if (grouped) value = projectGroup(node, node, rule);
                else {
                    String text = node.getTextContent();
                    if (rule.path("normalize").isArray() && rule.get("normalize").size() > 0) text = text.trim();
                    if (rule.has("maxLength") && text.codePointCount(0, text.length()) > rule.get("maxLength").asInt()) continue;
                    if (rule.has("excludePrefixes") && hasExcludedPrefix(text, rule)) continue;
                    switch (rule.get("type").asText()) {
                        case "integer":
                            if (!text.matches("[+-]?[0-9]+")) throw new IllegalArgumentException("Invalid integer");
                            value = BigIntegerNode.valueOf(new BigInteger(text)); break;
                        case "boolean":
                            if (!text.equals("true") && !text.equals("false")) throw new IllegalArgumentException("Invalid boolean");
                            value = BooleanNode.valueOf(Boolean.parseBoolean(text)); break;
                        default: value = TextNode.valueOf(text);
                    }
                }
                if (!rule.path("unique").asBoolean() || seen.add(value)) values.add(value);
            }
            if (grouped || rule.path("many").asBoolean(true)) result.set(entry.getKey(), values);
            else if (values.size() > 1) throw new IllegalArgumentException("Multiple values for scalar " + entry.getKey());
            else if (values.size() == 1) result.set(entry.getKey(), values.get(0));
        }
        return result;
    }

    private static boolean hasExcludedPrefix(String text, JsonNode rule) {
        String delimiters = rule.path("prefixDelimiters").textValue();
        for (JsonNode entry : rule.get("excludePrefixes")) {
            String prefix = entry.textValue();
            int end = prefix.length();
            if (text.regionMatches(true, 0, prefix, 0, end)
                    && (delimiters == null || text.length() == end || delimiters.indexOf(text.codePointAt(end)) >= 0))
                return true;
        }
        return false;
    }

    private static boolean selectsOnlyValue(JsonNode fields) {
        for (JsonNode field : fields) {
            JsonNode selector = field.get("select");
            Iterable<JsonNode> paths = selector.isArray() ? selector : List.of(selector);
            for (JsonNode path : paths) {
                if (!":value".equals(path.textValue())) return false;
            }
        }
        return true;
    }

    /** Start fields delimit groups. Leading authority metadata belongs to the first value, if present. */
    private static List<Node> occurrences(Node element, String start, boolean valueOnly) {
        List<Node> groups = new ArrayList<>();
        Node current = null;
        for (Node child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (!(child instanceof Element field) || !"field".equals(field.getLocalName())) continue;
            String fieldName = field.hasAttribute("name") ? field.getAttribute("name") : "value";
            if (start.equals(fieldName)) {
                if (current == null || !groups.isEmpty()) current = element.cloneNode(false);
                groups.add(current);
            } else if (groups.isEmpty()) {
                // A leading language cannot affect a projection that only reads value.
                if (valueOnly && "language".equals(fieldName)) continue;
                if (!"value".equals(start) || !Set.of("authority", "confidence").contains(fieldName))
                    throw new IllegalArgumentException("Ambiguous occurrence: field " + fieldName + " precedes " + start);
                if (current == null) current = element.cloneNode(false);
            }
            current.appendChild(child.cloneNode(true));
        }
        return groups;
    }

    public static String canonicalHash(JsonNode data) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(JSON.writeValueAsString(canonical(data)).getBytes(StandardCharsets.UTF_8));
        return "sha256:" + HexFormat.of().formatHex(digest);
    }

    private static JsonNode canonical(JsonNode node) {
        if (node.isObject()) {
            ObjectNode sorted = JSON.createObjectNode();
            TreeSet<String> names = new TreeSet<>();
            node.fieldNames().forEachRemaining(names::add);
            names.forEach(name -> sorted.set(name, canonical(node.get(name))));
            return sorted;
        }
        if (node.isArray()) {
            ArrayNode array = JSON.createArrayNode();
            node.forEach(value -> array.add(canonical(value)));
            return array;
        }
        return node;
    }
}
