package org.lareferencia.core.worker.validation;

import org.lareferencia.core.worker.validation.xpath.XPathElementSelectedRule;
import org.lareferencia.core.worker.validation.xpath.XPathSelectedRule;

/** Reusable editor behaviors supported by the rule's contracts and metadata. */
public record RuleCapabilities(boolean occurrenceSelector, boolean xpathAssertion, boolean individualValues,
        String fixedQuantifier, boolean elementSelector) {
    public RuleCapabilities(boolean occurrenceSelector, boolean xpathAssertion, boolean individualValues, String fixedQuantifier) {
        this(occurrenceSelector, xpathAssertion, individualValues, fixedQuantifier, false);
    }

    static RuleCapabilities forRule(Class<?> type, ValidatorRuleMeta meta) {
        return new RuleCapabilities(XPathSelectedRule.class.isAssignableFrom(type), meta.xpathAssertion(),
                IValidatorFieldContentRule.class.isAssignableFrom(type),
                meta.fixedQuantifier().isEmpty() ? null : meta.fixedQuantifier(),
                XPathElementSelectedRule.class.isAssignableFrom(type));
    }
}
