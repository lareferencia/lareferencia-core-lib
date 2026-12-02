package org.lareferencia.core.worker.validation.xpath;

/** Identifies the configuration field that could not be compiled or evaluated. */
public final class XPathRuleException extends IllegalArgumentException {
    private final String code;
    private final String field;

    public XPathRuleException(String code, String field, String message) {
        super(message);
        this.code = code;
        this.field = field;
    }

    public String getCode() {
        return code;
    }

    public String getField() {
        return field;
    }
}
