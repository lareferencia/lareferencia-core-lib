package org.lareferencia.core.worker.validation.validator;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.ValidatorRuleResult;
import org.lareferencia.core.worker.validation.xpath.XPathOccurrenceSelector;
import org.lareferencia.core.worker.validation.xpath.XPathSelectedRule;

/** Apply the configured vocabulary and quantifier to the selected values. */
@ValidatorRuleMeta
@JsonIgnoreProperties("fieldname")
public final class ControlledValueValidatorRuleXPath extends ControlledValueFieldContentValidatorRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public ValidatorRuleResult validate(OAIRecordMetadata metadata) {
        return XPathContentValidation.evaluate(this, selector.select(metadata, false));
    }
}
