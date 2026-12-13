package org.lareferencia.core.worker.validation;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonInclude;

/** One evaluated comparison or group, in source order. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record EvaluationStep(String label, boolean valid, List<EvaluationStep> children, Values values) {
    public EvaluationStep {
        children = List.copyOf(children);
    }

    /** Refers to a contiguous slice of preview occurrences, including repeated values. */
    public record Values(int offset, int total, int matched, QuantifierValues quantifier) {}
}
