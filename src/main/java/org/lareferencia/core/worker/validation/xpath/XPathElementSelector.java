package org.lareferencia.core.worker.validation.xpath;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.IdentityHashMap;
import java.util.Set;
import javax.xml.xpath.XPathNodes;
import lombok.Getter;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta.Documentation;
import org.w3c.dom.Node;

/** Select the outermost matching elements so a selected subtree is handled once. */
public final class XPathElementSelector {
    @Getter @SchemaProperty(order = 0, required = true, uiType = "textarea", documentation = {
            @Documentation(language = "es", name = "Elementos a eliminar (XPath)"),
            @Documentation(language = "en", name = "Elements to remove (XPath)"),
            @Documentation(language = "pt", name = "Elementos a eliminar (XPath)")
    })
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

    public synchronized List<Node> select(OAIRecordMetadata metadata) {
        validateConfiguration();
        var document = metadata.getDOMDocument();
        List<Node> matches = new ArrayList<>();
        for (Node node : compiled.apply(document)) {
            if (node.getNodeType() != Node.ELEMENT_NODE || node == document.getDocumentElement()) {
                throw new XPathRuleException("XPATH_ELEMENT_TYPE", "expression",
                        "Select XML elements other than the document root.");
            }
            matches.add(node);
        }

        Set<Node> selected = Collections.newSetFromMap(new IdentityHashMap<>());
        selected.addAll(matches);
        List<Node> roots = new ArrayList<>();
        for (Node match : matches) {
            if (!hasSelectedAncestor(match, selected)) roots.add(match);
        }
        return roots;
    }

    private static boolean hasSelectedAncestor(Node match, Set<Node> selected) {
        for (Node parent = match.getParentNode(); parent != null; parent = parent.getParentNode()) {
            if (selected.contains(parent)) return true;
        }
        return false;
    }
}
