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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Usá XPath para delimitar los valores que deben pertenecer al vocabulario. Ingresá los términos tal como aparecen en el XML. Con «Todos», cada valor seleccionado tiene que estar en la lista.",
                    example = "Generá el selector desde dc.language.iso y admití es y pt. «es» está en la lista y «spa» queda fuera. Otros campos de idioma quedan fuera de la selección."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Use XPath to select the values that must belong to the vocabulary. Enter the terms as they appear in the XML. With “All”, each selected value must be in the list.",
                    example = "Generate the selector from dc.language.iso and allow es and pt. “es” is in the list and “spa” is outside the vocabulary. Other language fields are outside this selection."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Use XPath para delimitar os valores que devem pertencer ao vocabulário. Introduza os termos tal como aparecem no XML. Com «Todas», cada valor selecionado tem de constar da lista.",
                    example = "Gere o seletor a partir de dc.language.iso e admita es e pt. O código «es» consta da lista e «spa» fica de fora. Os restantes campos de idioma ficam fora da seleção.")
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
