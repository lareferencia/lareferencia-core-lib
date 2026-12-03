package org.lareferencia.core.worker.validation.xpath;

import java.util.Map;
import org.lareferencia.core.worker.validation.RuleConfigurationException;

/** Identifies the XPath field that could not be compiled or evaluated. */
public final class XPathRuleException extends RuleConfigurationException {
    public XPathRuleException(String code, String field, String message) {
        super(code, field, message, Map.of());
    }
}
