package org.lareferencia.core.worker.validation.transformer;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.xpath.XPathOccurrenceSelector;
import org.lareferencia.core.worker.validation.xpath.XPathSelectedRule;
import org.w3c.dom.Node;

/** Keep the first selected value in document order, across the entire selection. */
@ValidatorRuleMeta(
        category = "cleanup",
        xoaiExample = "dc.date.available",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Seleccioná las fechas de disponibilidad con XPath. Se conserva la primera de la selección en orden documental y se eliminan las siguientes."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Select availability dates with XPath. The first selected date in document order is kept and subsequent matches are removed."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Selecione as datas de disponibilidade com XPath. A primeira data selecionada na ordem do documento é mantida e as seguintes são removidas.")
        })
public final class RemoveAllButFirstOccurrencesRuleXPath extends AbstractTransformerRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) {
        List<Node> selected = selector.select(metadata, false);
        for (int index = 1; index < selected.size(); index++) {
            metadata.removeNode(selected.get(index));
        }
        return selected.size() > 1;
    }
}
