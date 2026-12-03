package org.lareferencia.core.worker.validation.validator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.xml.xpath.XPathNodes;
import org.w3c.dom.Node;

import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractValidatorRule;
import org.lareferencia.core.worker.validation.QuantifierValues;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.ValidatorRuleResult;
import org.lareferencia.core.worker.validation.xpath.XPathEvaluation;
import org.lareferencia.core.worker.validation.xpath.XPathEvaluator;
import org.lareferencia.core.worker.validation.xpath.XPathRuleException;

import lombok.Getter;

/** A record-level boolean assertion or node selection with an optional applicability condition. */
@ValidatorRuleMeta(
        category = "conditions",
        xpathAssertion = true,
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Elegí si querés evaluar una condición booleana XPath 1.0 o contar los nodos seleccionados y comparar el total con la cantidad esperada. «Aplicar cuando» admite otra condición booleana. Si es falsa, el registro queda como «No aplica» para esta regla.",
                    example = "Para exigir un título principal, usá el modo de nodos con //xoai:element[@name='title']/xoai:element[@name='none']/xoai:field[@name='value'] y pedí al menos una coincidencia. Dos títulos también cumplen."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Choose a true/false XPath 1.0 assertion or select nodes and compare their count with the expected number. “Apply when” takes a separate boolean condition. A false condition marks the rule as not applicable to that record.",
                    example = "To require a main title, select nodes with //xoai:element[@name='title']/xoai:element[@name='none']/xoai:field[@name='value'] and require at least one match. Two titles also pass."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Escolha entre avaliar uma condição booleana em XPath 1.0 e contar os nós selecionados. No segundo modo, indique quantas correspondências espera encontrar. «Aplicar quando» aceita uma condição booleana independente. Se for falsa, a regra não se aplica ao registo.",
                    example = "Para exigir um título principal, selecione nós com //xoai:element[@name='title']/xoai:element[@name='none']/xoai:field[@name='value'] e exija pelo menos uma correspondência. Dois títulos também satisfazem a regra.")
        })
public final class XPathValidatorRule extends AbstractValidatorRule {
    @Getter @SchemaProperty(uiType = "textarea", order = 1)
    private String applyWhen;

    @Getter @SchemaProperty(choices = {"BOOLEAN", "NODE_COUNT"}, defaultValue = "BOOLEAN", initialValue = "NODE_COUNT", order = 2)
    private String mode = "BOOLEAN";

    @Getter @SchemaProperty(uiType = "textarea", required = true, order = 3)
    private String expression;

    @Getter @SchemaProperty(type = "object", order = 4)
    private Map<String, String> namespaces = Map.of();

    private record CompiledRule(Predicate<Node> condition, Predicate<Node> assertion, Function<Node, XPathNodes> selection) {}
    private CompiledRule compiled;

    public synchronized void setApplyWhen(String value) { applyWhen = value; compiled = null; }
    public synchronized void setMode(String value) { mode = value; compiled = null; }
    public synchronized void setExpression(String value) { expression = value; compiled = null; }

    public synchronized void setNamespaces(Map<String, String> value) {
        namespaces = value == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(value));
        compiled = null;
    }

    /** Used by profile writes, import, and preview before the rule is used on any record. */
    @Override
    public synchronized void validateConfiguration() {
        boolean countNodes = "NODE_COUNT".equals(mode);
        if (!countNodes && !"BOOLEAN".equals(mode)) {
            throw new XPathRuleException("XPATH_INVALID_MODE", "mode", "Choose BOOLEAN or NODE_COUNT.");
        }
        if (countNodes && quantifier != QuantifierValues.ONE_ONLY && quantifier != QuantifierValues.ONE_OR_MORE
                && quantifier != QuantifierValues.ZERO_ONLY) {
            throw new XPathRuleException("XPATH_INVALID_QUANTIFIER", "quantifier", "Choose ONE_ONLY, ONE_OR_MORE or ZERO_ONLY.");
        }
        if (compiled == null) {
            var xpath = new XPathEvaluator(namespaces);
            Predicate<Node> condition = applyWhen == null || applyWhen.isBlank() ? null : xpath.booleanExpression(applyWhen, "applyWhen");
            compiled = countNodes
                    ? new CompiledRule(condition, null, xpath.nodeSelection(expression, "expression"))
                    : new CompiledRule(condition, xpath.booleanExpression(expression, "expression"), null);
        }
    }

    @Override
    public synchronized ValidatorRuleResult validate(OAIRecordMetadata metadata) {
        validateConfiguration();
        Node document = metadata.getDOMDocument();
        Boolean condition = compiled.condition == null ? null : compiled.condition.test(document);
        boolean applicable = !Boolean.FALSE.equals(condition);
        XPathEvaluation evaluation;
        boolean valid;
        if (!applicable) {
            valid = true;
            evaluation = new XPathEvaluation(false, null, null, List.of());
        } else if (compiled.selection != null) {
            XPathNodes nodes = compiled.selection.apply(document);
            valid = quantifier.matchesSelectedNodes(nodes.size());
            evaluation = new XPathEvaluation(condition, null, nodes.size(), isStoreOccurrences() ? sample(nodes) : List.of());
        } else {
            valid = compiled.assertion.test(document);
            evaluation = new XPathEvaluation(condition, valid, null, List.of());
        }
        var result = new ValidatorRuleResult(this, valid, List.of());
        result.setApplicable(applicable);
        result.setXPathEvaluation(evaluation);
        return result;
    }

    private List<String> sample(XPathNodes nodes) {
        final int maxValues = 10, maxCodePoints = 160;
        var sample = new ArrayList<String>();
        for (Node node : nodes) {
            if (sample.size() == maxValues) break;
            String value = node.getTextContent();
            if (value == null) value = node.getNodeName();
            int end = value.offsetByCodePoints(0, Math.min(maxCodePoints, value.codePointCount(0, value.length())));
            sample.add(end < value.length() ? value.substring(0, end) + "…" : value);
        }
        return sample;
    }
}
