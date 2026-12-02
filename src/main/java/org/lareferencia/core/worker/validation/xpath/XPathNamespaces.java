package org.lareferencia.core.worker.validation.xpath;

import java.net.URI;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

import javax.xml.XMLConstants;
import javax.xml.namespace.NamespaceContext;

import org.w3c.dom.DOMException;
import org.w3c.dom.Document;

/** Each compiled rule owns its bindings, independent of the prefixes used in the harvested XML. */
final class XPathNamespaces implements NamespaceContext {
    private final Map<String, String> bindings = new HashMap<>(Map.of(
            "xsi", XMLConstants.W3C_XML_SCHEMA_INSTANCE_NS_URI,
            "oai20", "http://www.openarchives.org/OAI/2.0/",
            "oai_dc", "http://www.openarchives.org/OAI/2.0/oai_dc/",
            "dc", "http://purl.org/dc/elements/1.1/",
            "xoai", "http://www.lyncode.com/xoai",
            XMLConstants.XML_NS_PREFIX, XMLConstants.XML_NS_URI,
            XMLConstants.XMLNS_ATTRIBUTE, XMLConstants.XMLNS_ATTRIBUTE_NS_URI));

    XPathNamespaces(Map<String, String> custom, Document document) {
        for (var entry : custom.entrySet()) {
            String prefix = entry.getKey();
            String uri = entry.getValue();
            if (prefix == null || prefix.isBlank() || "xml".equalsIgnoreCase(prefix) || "xmlns".equalsIgnoreCase(prefix)
                    || uri == null || uri.isBlank() || XMLConstants.XML_NS_URI.equals(uri) || XMLConstants.XMLNS_ATTRIBUTE_NS_URI.equals(uri)) {
                throw invalidNamespace();
            }
            try {
                // Let the XML implementation validate the full Unicode NCName production.
                document.createElementNS(uri, prefix + ":node");
                if (!URI.create(uri).isAbsolute()) throw invalidNamespace();
            } catch (IllegalArgumentException | DOMException e) {
                throw invalidNamespace();
            }
            bindings.put(prefix, uri);
        }
    }

    private XPathRuleException invalidNamespace() {
        return new XPathRuleException("XPATH_INVALID_NAMESPACE", "namespaces", "Use a non-reserved XML prefix and an absolute namespace URI.");
    }

    @Override public String getNamespaceURI(String prefix) {
        return bindings.getOrDefault(Objects.requireNonNull(prefix), XMLConstants.NULL_NS_URI);
    }

    @Override public Iterator<String> getPrefixes(String namespaceURI) {
        Objects.requireNonNull(namespaceURI);
        return bindings.entrySet().stream().filter(e -> namespaceURI.equals(e.getValue())).map(Map.Entry::getKey).iterator();
    }

    @Override public String getPrefix(String namespaceURI) {
        Iterator<String> matches = getPrefixes(namespaceURI);
        return matches.hasNext() ? matches.next() : null;
    }
}
