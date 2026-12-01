package org.lareferencia.core.worker.validation.validator;

/** Stable codes for messages produced by a rule, alongside their historical report text. */
public enum ValidationDiagnostic {
    NO_OCCURRENCES("no_occurrences_found"),
    NO_REPORTABLE_VALUES("no_reportable_values_found"),
    NO_VOCABULARY_OCCURRENCES("no_vocabulary_occurrences_found"),
    NULL_VALUE("NULL"),
    EMPTY_VALUE("NULL or Empty"),
    INVALID_YEAR("Regex not parsing a valid year value"),
    URL_AVAILABLE("OK"),
    URL_UNAVAILABLE("ERROR"),
    MALFORMED_URL("MalformedURL"),
    UNKNOWN_HOST("UnknownHost"),
    CONNECTION_ERROR("ConnectionError"),
    URL_CHECK_FAILED("UnknownError");

    private final String reportText;

    ValidationDiagnostic(String reportText) {
        this.reportText = reportText;
    }

    public String reportText() {
        return reportText;
    }
}
