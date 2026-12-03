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
@ValidatorRuleMeta(
        category = "vocabularies",
        xoaiExample = "dc.language.*",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Seleccioná los códigos de idioma con XPath. Para exigir que cada código figure en la lista, cargá los valores admitidos y elegí el cuantificador «Todos»."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Select language codes with XPath. To require every code to be on the list, enter the allowed values and choose the “All” quantifier."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Selecione os códigos de idioma com XPath. Para exigir que cada código conste da lista, indique os valores permitidos e escolha o quantificador «Todas».")
        })
@JsonIgnoreProperties("fieldname")
public final class ControlledValueValidatorRuleXPath extends ControlledValueFieldContentValidatorRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public ValidatorRuleResult validate(OAIRecordMetadata metadata) {
        return XPathContentValidation.evaluate(this, selector.select(metadata, false));
    }
}
