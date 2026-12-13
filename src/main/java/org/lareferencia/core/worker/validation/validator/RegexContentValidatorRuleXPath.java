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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Seleccioná primero las ocurrencias con XPath y aplicá la expresión regular al texto completo de cada una. Esto permite comprobar el formato solo en los nodos que cumplen el selector.",
                    example = "Generá el XPath desde dc.date.issued. Con [0-9]{4}-[0-9]{2}, el valor 2024-06 cumple y 2024 falla. Las fechas en dc.date.available quedan fuera."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select occurrences with XPath first, then apply the regular expression to the entire text of each occurrence. This restricts the format check to nodes matched by the selector.",
                    example = "Generate the XPath from dc.date.issued. With [0-9]{4}-[0-9]{2}, the value 2024-06 passes and 2024 fails. Dates in dc.date.available are outside the selection."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Selecione primeiro as ocorrências com XPath e aplique a expressão regular ao texto completo de cada uma. Assim pode verificar o formato apenas nos nós abrangidos pelo seletor.",
                    example = "Gere o XPath a partir de dc.date.issued. Com [0-9]{4}-[0-9]{2}, o valor 2024-06 cumpre e 2024 falha. As datas em dc.date.available ficam fora da seleção.")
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
