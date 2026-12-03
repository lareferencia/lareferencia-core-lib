package org.lareferencia.core.worker.validation.transformer;

import java.util.HashSet;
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
        xoaiExample = "dc.identifier.doi.*",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Seleccioná con XPath únicamente los elementos de DOI para eliminar valores repetidos dentro de esa selección."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Use XPath to select only the DOI elements and remove repeated values within that selection."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Selecione com XPath apenas os elementos de DOI para remover valores repetidos nessa seleção.")
        })
public final class RemoveDuplicateOccurrencesRuleXPath extends AbstractTransformerRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) {
        boolean changed = false;
        var seen = new HashSet<String>();
        for (Node node : selector.select(metadata, false)) {
            if (!seen.add(node.getFirstChild().getNodeValue())) {
                metadata.removeNode(node);
                changed = true;
            }
        }
        return changed;
    }
}
