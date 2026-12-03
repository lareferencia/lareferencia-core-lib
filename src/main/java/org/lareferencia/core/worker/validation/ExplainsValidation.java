package org.lareferencia.core.worker.validation;

import org.lareferencia.core.metadata.OAIRecordMetadata;

/** Optional preview capability. Profile workers continue to use IValidatorRule.validate. */
public interface ExplainsValidation extends IValidatorRule {
    record Preview(ValidatorRuleResult result, EvaluationStep explanation) {}

    Preview explain(OAIRecordMetadata metadata);

    static Preview preview(IValidatorRule rule, OAIRecordMetadata metadata) {
        return rule instanceof ExplainsValidation capable
                ? capable.explain(metadata) : new Preview(rule.validate(metadata), null);
    }
}
