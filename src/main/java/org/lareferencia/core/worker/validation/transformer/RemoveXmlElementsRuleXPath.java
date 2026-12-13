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
import org.lareferencia.core.worker.validation.xpath.XPathElementSelectedRule;
import org.lareferencia.core.worker.validation.xpath.XPathElementSelector;
import org.w3c.dom.Node;

@ValidatorRuleMeta(
        category = "cleanup",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", name = "Eliminar elementos XML · XPath",
                    help = "Elimina cada elemento seleccionado con todo su contenido.",
                    usage = "Escribí un XPath que seleccione los elementos a eliminar. En «Ver coincidencias» podés inspeccionar los bloques antes de aplicar la regla.",
                    example = "Para eliminar un título alternativo XOAI, seleccioná el grupo title cuyo campo titleType contiene AlternativeTitle. Se retiran el título, el idioma y el tipo juntos."),
            @ValidatorRuleMeta.Documentation(language = "en", name = "Remove XML elements · XPath",
                    help = "Removes each selected element and all its contents.",
                    usage = "Enter an XPath that selects the elements to remove. Use Show matches to inspect the XML blocks before applying the rule.",
                    example = "To remove an alternative XOAI title, select the title group whose titleType field contains AlternativeTitle. The title, language and type are removed together."),
            @ValidatorRuleMeta.Documentation(language = "pt", name = "Eliminar elementos XML · XPath",
                    help = "Elimina cada elemento selecionado e todo o seu conteúdo.",
                    usage = "Introduza um XPath que selecione os elementos a eliminar. Use «Ver correspondências» para consultar os blocos de XML antes de aplicar a regra.",
                    example = "Para eliminar um título alternativo em XOAI, selecione o grupo title cujo campo titleType contém AlternativeTitle. O título, o idioma e o tipo são eliminados em conjunto.")
        })
public final class RemoveXmlElementsRuleXPath extends AbstractTransformerRule implements XPathElementSelectedRule {
    @Getter @Setter @JsonUnwrapped
    private XPathElementSelector selector = new XPathElementSelector();

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) {
        List<Node> selected = selector.select(metadata);
        for (Node element : selected) {
            element.getParentNode().removeChild(element);
        }
        return !selected.isEmpty();
    }
}
