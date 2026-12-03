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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Seleccioná con XPath los nodos que contienen el texto que querés medir. Indicá la longitud mínima y máxima, ambas incluidas. El cuantificador se aplica a los resultados individuales de la selección.",
                    example = "Generá el XPath desde dc.title.none y fijá el intervalo de 5 a 80. Un título principal «Atlas» cumple aunque el registro tenga un subtítulo más largo en dc.title.subtitle."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select the nodes containing the text to measure with XPath. Set inclusive length limits. The quantifier applies to the individual results in that selection.",
                    example = "Generate the XPath from dc.title.none and set the range to 5–80. A main title of “Atlas” passes even if the record has a longer subtitle in dc.title.subtitle."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Selecione com XPath os nós que contêm o texto a medir. Defina os limites de comprimento, incluindo os dois extremos. O quantificador aplica-se aos resultados individuais da seleção.",
                    example = "Gere o XPath a partir de dc.title.none e defina o intervalo de 5 a 80. O título principal «Atlas» satisfaz a regra mesmo que o registo tenha um subtítulo mais longo em dc.title.subtitle.")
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
