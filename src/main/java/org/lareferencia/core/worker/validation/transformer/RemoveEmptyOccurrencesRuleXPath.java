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

@ValidatorRuleMeta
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
