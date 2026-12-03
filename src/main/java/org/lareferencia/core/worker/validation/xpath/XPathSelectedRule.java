package org.lareferencia.core.worker.validation.xpath;

import org.lareferencia.core.worker.validation.RuleConfigurationCheck;

/** A rule whose input occurrences are selected by XPath on the record DOM. */
public interface XPathSelectedRule extends RuleConfigurationCheck {
    @Override
    default void validateConfiguration() {
        getSelector().validateConfiguration();
    }

    XPathOccurrenceSelector getSelector();
}
