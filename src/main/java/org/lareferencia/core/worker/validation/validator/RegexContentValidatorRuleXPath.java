package org.lareferencia.core.worker.validation.validator;

import org.lareferencia.core.worker.validation.ValidatorRuleResult;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.xpath.XPathOccurrenceSelector;
import org.lareferencia.core.worker.validation.xpath.XPathSelectedRule;

@ValidatorRuleMeta(
        category = "values",
        xoaiExample = "dc.date.*",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Elegí las fechas con XPath. Usá [0-9]{4} como expresión regular si cada valor debe contener únicamente el año."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Select dates with XPath. Use [0-9]{4} as the regular expression when each value must contain just the year."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Selecione as datas com XPath. Use [0-9]{4} como expressão regular se cada valor deve conter apenas o ano.")
        })
@JsonIgnoreProperties("fieldname")
public final class RegexContentValidatorRuleXPath extends RegexFieldContentValidatorRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public void validateConfiguration() {
        XPathSelectedRule.super.validateConfiguration();
        if (getRegexString() == null) throw new IllegalArgumentException("Enter a regular expression.");
    }

    @Override
    public ValidatorRuleResult validate(OAIRecordMetadata metadata) {
        return XPathContentValidation.evaluate(this, selector.select(metadata, false));
    }
}
