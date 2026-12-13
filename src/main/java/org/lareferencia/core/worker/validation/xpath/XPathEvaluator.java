package org.lareferencia.core.worker.validation.xpath;

import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.function.Function;
import java.util.function.Predicate;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathEvaluationResult;
import javax.xml.xpath.XPathEvaluationResult.XPathResultType;
import javax.xml.xpath.XPathExpression;
import javax.xml.xpath.XPathExpressionException;
import javax.xml.xpath.XPathFactory;
import javax.xml.xpath.XPathFactoryConfigurationException;
import javax.xml.xpath.XPathNodes;

import org.w3c.dom.Document;
import org.w3c.dom.Node;

/** Evaluates XPath 1.0 against an existing DOM with no external functions, variables or resources. */
public final class XPathEvaluator {
    // Skip quoted literals, then check function calls and variables. The JDK parser handles XPath syntax.
    private static final String NAME = "[\\p{L}_][\\p{L}\\p{M}\\p{N}_.\\-\\u00b7]*+";
    private static final Pattern TOKENS = Pattern.compile("'[^']*+'|\"[^\"]*+\"|\\$|(" + NAME + "(?::" + NAME + ")?)(\\s*\\()?");
    private static final Set<String> FUNCTIONS = Set.of("last", "position", "count", "id", "local-name", "namespace-uri",
            "name", "string", "concat", "starts-with", "contains", "substring-before", "substring-after", "substring",
            "string-length", "normalize-space", "translate", "boolean", "not", "true", "false", "lang", "number", "sum",
            "floor", "ceiling", "round", "and", "or", "mod", "div", "node", "text", "comment", "processing-instruction");

    private final XPath xpath;
    private final Document probe;

    public XPathEvaluator(Map<String, String> namespaces) {
        try {
            probe = DocumentBuilderFactory.newDefaultNSInstance().newDocumentBuilder().newDocument();
            var factory = XPathFactory.newDefaultInstance();
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            xpath = factory.newXPath();
            xpath.setNamespaceContext(new XPathNamespaces(namespaces, probe));
        } catch (ParserConfigurationException | XPathFactoryConfigurationException e) {
            throw new IllegalStateException("Cannot initialize the secure XPath engine", e);
        }
    }

    /** Compile a record condition without XPath's implicit truth-value conversion. */
    public Predicate<Node> booleanExpression(String source, String field) {
        XPathExpression compiled = compile(source, field, XPathResultType.BOOLEAN);
        return node -> (Boolean) evaluate(compiled, node, field, XPathResultType.BOOLEAN).value();
    }

    /** Return the actual selected nodes so transformations can reuse the same XPath semantics. */
    public Function<Node, XPathNodes> nodeSelection(String source, String field) {
        XPathExpression compiled = compile(source, field, XPathResultType.NODESET);
        return node -> (XPathNodes) evaluate(compiled, node, field, XPathResultType.NODESET).value();
    }

    private synchronized XPathExpression compile(String source, String field, XPathResultType type) {
        if (source == null || source.isBlank()) throw invalid(field);
        var tokens = TOKENS.matcher(source);
        while (tokens.find()) {
            if (tokens.group().equals("$") || (tokens.group(2) != null && !FUNCTIONS.contains(tokens.group(1)))) {
                throw invalid(field);
            }
        }
        try {
            XPathExpression compiled = xpath.compile(source);
            // With standard XPath 1.0 functions and no variables, the expression's type is fixed.
            evaluate(compiled, probe, field, type);
            return compiled;
        } catch (XPathExpressionException e) {
            throw invalid(field);
        }
    }

    private static XPathRuleException invalid(String field) {
        return new XPathRuleException("XPATH_INVALID_EXPRESSION", field, "Invalid XPath 1.0 expression or unbound prefix.");
    }

    private static XPathEvaluationResult<?> evaluate(XPathExpression compiled, Node context, String field, XPathResultType expected) {
        try {
            XPathEvaluationResult<?> result;
            // JAXP expressions are not thread safe.
            synchronized (compiled) {
                result = compiled.evaluateExpression(context);
            }
            if (result.type() != expected) {
                throw new XPathRuleException("XPATH_RESULT_TYPE", field, "Expected " + expected + " but received " + result.type());
            }
            return result;
        } catch (XPathExpressionException e) {
            throw new XPathRuleException("XPATH_EVALUATION_ERROR", field, "Could not evaluate the XPath expression.");
        }
    }

}
