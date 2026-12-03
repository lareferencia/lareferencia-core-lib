package org.lareferencia.core.worker.validation.transformer;


import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.xpath.XPathOccurrenceSelector;
import org.lareferencia.core.worker.validation.xpath.XPathSelectedRule;
import org.w3c.dom.Node;

@ValidatorRuleMeta(
        category = "cleanup",
        xoaiExample = "dc.description.*",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Seleccioná los elementos de valor con XPath, incluidos los vacíos. La regla elimina los que carecen de contenido o solo tienen espacios."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Select the value elements with XPath, including empty elements. The rule removes empty and whitespace-only values."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Selecione os elementos de valor com XPath, incluindo os vazios. A regra remove os que estão vazios ou contêm apenas espaços.")
        })
public final class RemoveEmptyOccurrencesRuleXPath extends AbstractTransformerRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) {
        boolean changed = false;
        for (Node node : selector.select(metadata, true)) {
            if (node.getTextContent().trim().isEmpty()) {
                metadata.removeNode(node);
                changed = true;
            }
        }
        return changed;
    }
}
