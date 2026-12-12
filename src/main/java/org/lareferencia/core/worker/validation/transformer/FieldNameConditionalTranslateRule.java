
/*
 *   Copyright (c) 2013-2022. LA Referencia / Red CLARA and others
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *   This file is part of LA Referencia software platform LRHarvester v4.x
 *   For any further information please contact Lautaro Matas <lmatas@gmail.com>
 */

package org.lareferencia.core.worker.validation.transformer;

import org.lareferencia.core.metadata.MedatadaDOMHelper;
import lombok.Getter;
import lombok.Setter;

import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.w3c.dom.Node;

/**
 * Transformation rule that conditionally translates field names based on XPath
 * expressions.
 * <p>
 * Renames fields matching the source XPath to the target field name.
 * </p>
 * 
 * @author LA Referencia Team
 */
@ValidatorRuleMeta(
        category = "mapping",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Escribí una expresión XPath que seleccione los nodos de valor que querés mover e indicá el campo XOAI de destino. El filtro puede usar el contenido de cada nodo. Activá «procesar todas» si hay más de 101 coincidencias.",
                    example = "Con //*[@name='subject']//*[@name='value'][.='Ciência'] y destino dc.subject.topic, únicamente las ocurrencias seleccionadas de Ciência pasan al destino."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Enter an XPath expression that selects the value nodes to move and specify the destination XOAI field. The filter can use each node’s content. Enable processing all occurrences if more than 101 nodes may match.",
                    example = "With //*[@name='subject']//*[@name='value'][.='Ciência'] and destination dc.subject.topic, only the selected occurrences of Ciência move to the destination."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Escreva uma expressão XPath que selecione os nós de valor a mover e indique o campo XOAI de destino. O filtro pode usar o conteúdo de cada nó. Ative o processamento de todas as ocorrências se puder haver mais de 101 correspondências.",
                    example = "Com //*[@name='subject']//*[@name='value'][.='Ciência'] e destino dc.subject.topic, apenas as ocorrências selecionadas de Ciência passam para o destino.")
        })
public class FieldNameConditionalTranslateRule extends AbstractTransformerRule {

	private static final int LEGACY_OCCURRENCE_LIMIT = 101;

    @Getter
    @Setter
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
    @SchemaProperty(defaultValue = "false", omitDefaultOnWrite = true, order = 3)
    private boolean processAllOccurrences;

	/**
	 * Target field name for the renamed fields.
	 */
	@Setter
	@Getter
	@SchemaProperty(order = 2)
	String targetFieldName;

	@Getter
	@SchemaProperty(order = 1)
	String sourceXPathExpression;

	/**
	 * Constructs a new field name conditional translate rule.
	 */
	public FieldNameConditionalTranslateRule() {
		super();
	}

	/**
	 * Sets the XPath expression for identifying source fields.
	 * 
	 * @param regexPattern the XPath expression pattern
	 */
	public void setSourceXPathExpression(String regexPattern) {
		this.sourceXPathExpression = regexPattern;
		// regexPredicate = Pattern.compile(regexPattern).asPredicate();
	}

	/**
	 * Transforms the record by renaming fields that match the source XPath.
	 * 
	 * @param record   the OAI record to transform
	 * @param metadata the metadata to transform
	 * @return true if any field name was translated, false otherwise
	 */
	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {

		boolean wasTransformed = false;

		// ciclo de reemplazo
		// recorre las ocurrencias del campo de nombre source creando instancias
		// con nombre target
		int i = 0;
		for (Node node : metadata.getFieldNodesByXPath(this.getSourceXPathExpression())) {

			// System.out.println( metadata.toString() );

			// Agrega instancia target con el contenido a reemplazar
			String occr = MedatadaDOMHelper.fieldText(node);
			metadata.addFieldOcurrence(this.getTargetFieldName(), occr);

			// System.out.println( metadata.toString() );

			// Remueve la actual
			metadata.removeNode(node);

			// System.out.println( metadata.toString() );

			// si entra al ciclo al menos una vez entonces transformó
			wasTransformed = true;

			i++;
			if (!processAllOccurrences && i >= LEGACY_OCCURRENCE_LIMIT)
				break;
		}

		return wasTransformed;
	}

}
