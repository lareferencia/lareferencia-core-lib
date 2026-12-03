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
        xoaiExample = "dc.title.*",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Seleccioná los títulos con XPath y exigí, por ejemplo, entre 5 y 200 caracteres por título."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Select titles with XPath and require, for example, 5 to 200 characters per title."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Selecione os títulos com XPath e exija, por exemplo, entre 5 e 200 caracteres por título.")
        })
@JsonIgnoreProperties("fieldname")
public final class ContentLengthValidatorRuleXPath extends ContentLengthFieldContentValidatorRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public ValidatorRuleResult validate(OAIRecordMetadata metadata) {
        return XPathContentValidation.evaluate(this, selector.select(metadata, false));
    }
}
