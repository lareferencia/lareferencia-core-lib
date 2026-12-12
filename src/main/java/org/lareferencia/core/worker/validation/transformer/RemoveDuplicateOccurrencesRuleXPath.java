package org.lareferencia.core.worker.validation.transformer;

import org.lareferencia.core.metadata.MedatadaDOMHelper;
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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Delimitá con XPath los elementos de valor entre los que se buscarán duplicados. Para cada texto repetido se conserva el primer elemento seleccionado con ese texto.",
                    example = "Generá el selector desde dc.identifier.doi. Dos DOI iguales en esa selección quedan en uno. Un valor igual en dc.identifier.uri queda fuera de la operación."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select the value elements to check for duplicates with XPath. For each repeated text, the first selected element with that text is kept.",
                    example = "Generate the selector from dc.identifier.doi. Two identical DOIs in that selection become one. An identical value in dc.identifier.uri is outside the operation."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Delimite com XPath os elementos de valor onde pretende procurar duplicados. Para cada texto repetido, conserva-se o primeiro elemento selecionado com esse texto.",
                    example = "Gere o seletor a partir de dc.identifier.doi. Dois DOI iguais nessa seleção ficam reduzidos a um. Um valor idêntico em dc.identifier.uri fica fora da operação.")
        })
public final class RemoveDuplicateOccurrencesRuleXPath extends AbstractTransformerRule implements XPathSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathOccurrenceSelector selector = new XPathOccurrenceSelector();

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) {
        boolean changed = false;
        var seen = new HashSet<String>();
        for (Node node : selector.select(metadata, false)) {
            if (!seen.add(MedatadaDOMHelper.fieldText(node))) {
                metadata.removeNode(node);
                changed = true;
            }
        }
        return changed;
    }
}
