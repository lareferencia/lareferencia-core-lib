package org.lareferencia.core.worker.validation.xpath;

import org.lareferencia.core.metadata.MedatadaDOMHelper;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import javax.xml.xpath.XPathNodes;
import lombok.Getter;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.w3c.dom.Node;

/** Select leaf elements before an operation can modify the document. */
public final class XPathOccurrenceSelector {
    @Getter @SchemaProperty(order = 0, required = true, uiType = "textarea")
    private String expression;
    @Getter @SchemaProperty(order = 1, type = "object")
    private Map<String, String> namespaces = Map.of();
    private Function<Node, XPathNodes> compiled;

    public synchronized void setExpression(String expression) {
        this.expression = expression;
        compiled = null;
    }

    public synchronized void setNamespaces(Map<String, String> namespaces) {
        this.namespaces = namespaces == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(namespaces));
        compiled = null;
    }

    public synchronized void validateConfiguration() {
        if (compiled == null) compiled = new XPathEvaluator(namespaces).nodeSelection(expression, "expression");
    }

    public synchronized List<Node> select(OAIRecordMetadata metadata, boolean includeEmpty) {
        validateConfiguration();
        var result = new ArrayList<Node>();
        for (Node node : compiled.apply(metadata.getDOMDocument())) {
            if (node.getNodeType() != Node.ELEMENT_NODE || node == metadata.getDOMDocument().getDocumentElement()) {
                throw incompatible();
            }
            for (Node child = node.getFirstChild(); child != null; child = child.getNextSibling()) {
                if (child.getNodeType() == Node.ELEMENT_NODE) throw incompatible();
            }
            // Legacy value rules read the first child; empty cleanup also needs childless elements.
            if (includeEmpty || (node.hasChildNodes() && MedatadaDOMHelper.fieldText(node) != null)) result.add(node);
        }
        return result;
    }

    private static XPathRuleException incompatible() {
        return new XPathRuleException("XPATH_OCCURRENCE_TYPE", "expression", "Select leaf elements containing metadata values.");
    }
}
