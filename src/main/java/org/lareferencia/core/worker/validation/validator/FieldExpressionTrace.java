package org.lareferencia.core.worker.validation.validator;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.EvaluationStep;

/** Follows the evaluator's operand stack for a single preview. */
final class FieldExpressionTrace {
    final OAIRecordMetadata metadata;
    private final Deque<EvaluationStep> steps = new ArrayDeque<>();

    FieldExpressionTrace(OAIRecordMetadata metadata) {
        this.metadata = metadata;
    }

    void comparison(String literal, boolean valid, EvaluationStep.Values values) {
        steps.push(new EvaluationStep(literal, valid, List.of(), values));
    }

    void operator(String label, int arity, boolean valid) {
        var children = new ArrayDeque<EvaluationStep>(arity);
        for (int i = 0; i < arity; i++) {
            children.addFirst(steps.pop());
        }
        steps.push(new EvaluationStep(label, valid, List.copyOf(children), null));
    }

    EvaluationStep root() {
        return steps.getFirst();
    }
}
