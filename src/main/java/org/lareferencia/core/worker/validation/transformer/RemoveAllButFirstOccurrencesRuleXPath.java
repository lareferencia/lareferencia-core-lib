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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Usá XPath para definir el conjunto de elementos de valor. La regla conserva el primero en orden de documento y retira todos los demás de esa selección. El orden del XML determina qué valor se conserva.",
                    example = "Generá el XPath desde dc.date.available. Si aparecen 2023 y después 2021, se conserva 2023. Las fechas en dc.date.issued quedan fuera del selector."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Use XPath to define the set of value elements. The rule keeps the first in document order and removes all other elements in that selection. XML order determines which value is kept.",
                    example = "Generate the XPath from dc.date.available. If 2023 occurs before 2021, the rule keeps 2023. Dates in dc.date.issued are outside the selector."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Use XPath para definir o conjunto de elementos de valor. A regra conserva o primeiro na ordem do documento e remove os restantes dessa seleção. A ordem no XML determina o valor que permanece.",
                    example = "Gere o XPath a partir de dc.date.available. Se 2023 aparecer antes de 2021, mantém-se 2023. As datas em dc.date.issued ficam fora do seletor.")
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
