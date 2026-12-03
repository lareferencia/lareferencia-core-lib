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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Seleccioná con XPath los elementos de valor que querés limpiar. Incluí en la selección los elementos vacíos para que la regla pueda retirarlos. También elimina los que contienen solo espacios.",
                    example = "Generá el XPath desde dc.identifier.uri. Al probarlo con un URI vacío y otro con texto, el resultado conserva el segundo."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select the value elements to clean with XPath. Include empty elements in the selection so that the rule can remove them. Elements containing only whitespace are also removed.",
                    example = "Generate the XPath from dc.identifier.uri. When tested with an empty URI and another containing text, the result keeps the latter."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Selecione com XPath os elementos de valor a limpar. Inclua os elementos vazios na seleção para que a regra os possa retirar. Os que contêm apenas espaços também são eliminados.",
                    example = "Gere o XPath a partir de dc.identifier.uri. Ao testar com um URI vazio e outro com texto, o resultado conserva o segundo.")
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
