package org.lareferencia.core.worker.validation.xpath;

import org.lareferencia.core.worker.validation.RuleConfigurationCheck;

/** A rule whose XPath can select XML elements together with their descendants. */
public interface XPathElementSelectedRule extends RuleConfigurationCheck {
    @Override
    default void validateConfiguration() {
        getSelector().validateConfiguration();
    }

    XPathElementSelector getSelector();
}
