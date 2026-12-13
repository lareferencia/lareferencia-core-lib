package org.lareferencia.core.worker.validation;

import java.util.Map;

/** An error that a rule editor can associate with a field and explain in the user's language. */
public class RuleConfigurationException extends IllegalArgumentException {
    private final String code;
    private final String field;
    private final Map<String, Object> parameters;

    public RuleConfigurationException(String code, String field, String message, Map<String, Object> parameters) {
        super(message);
        this.code = code;
        this.field = field;
        this.parameters = Map.copyOf(parameters);
    }

    public String getCode() { return code; }
    public String getField() { return field; }
    public Map<String, Object> getParameters() { return parameters; }
}
