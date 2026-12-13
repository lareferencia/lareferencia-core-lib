package org.lareferencia.core.worker.validation.validator;

import org.lareferencia.core.metadata.MedatadaDOMHelper;
import java.util.ArrayList;
import java.util.List;
import org.lareferencia.core.worker.validation.AbstractValidatorFieldContentRule;
import org.lareferencia.core.worker.validation.ValidatorRuleResult;
import org.w3c.dom.Node;

/** Apply the existing per-value check and quantifier to a selection of value elements. */
public final class XPathContentValidation {
    private XPathContentValidation() {}

    public static ValidatorRuleResult evaluate(AbstractValidatorFieldContentRule rule, List<Node> nodes) {
        var results = new ArrayList<ContentValidatorResult>();
        int validCount = 0;
        for (Node node : nodes) {
            var result = rule.validate(MedatadaDOMHelper.fieldText(node));
            results.add(result);
            if (result.isValid()) validCount++;
        }
        if (nodes.isEmpty()) results.add(ContentValidatorResult.diagnostic(false, ValidationDiagnostic.NO_OCCURRENCES));
        return new ValidatorRuleResult(rule, rule.getQuantifier().matchesFieldContent(validCount, nodes.size()), results);
    }
}
