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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.Translation;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.w3c.dom.Node;

import lombok.Getter;
import lombok.Setter;

/**
 * Transformation rule that translates field values based on priority-ordered
 * translations.
 * <p>
 * Matches field values against a prioritized list of translations and replaces
 * them with corresponding target values. Supports prefix matching and
 * occurrence replacement.
 * </p>
 * 
 * @author LA Referencia Team
 * @see AbstractTransformerRule
 */
@ValidatorRuleMeta(
        category = "mapping",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Ordená los pares por prioridad. Se buscan en ese orden en el campo de origen. Para detener la búsqueda en el primer par que coincida, desactivá la opción de reemplazar todas las coincidencias.",
                    example = "Con book → Livro antes de report → Relatório, un registro que contenga ambos recibe Livro en un destino vacío si se usa la primera coincidencia."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Order the pairs by priority. The source field is searched in that order. To stop at the first matching pair, turn off the option to replace all matches.",
                    example = "Put book → Livro before report → Relatório. If the record contains both terms and the destination is empty, the first match adds “Livro”."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Ordene os pares por prioridade. A pesquisa no campo de origem segue essa ordem. Para terminar a pesquisa no primeiro par que corresponda ao valor, desative a opção de substituir todas as correspondências.",
                    example = "Coloque book → Livro antes de report → Relatório. No modo de primeira correspondência, um registo com ambos recebe Livro num destino vazio.")
        })
public class FieldContentPriorityTranslateRule extends AbstractTransformerRule {

	private static Logger logger = LogManager.getLogger(FieldContentPriorityTranslateRule.class);

	@Getter
	@SchemaProperty(order = 5)
	List<Translation> translationArray;

	@Setter
	@Getter
	@SchemaProperty(order = 1)
	String testFieldName;

	@Setter
	@Getter
	@SchemaProperty(order = 2)
	String writeFieldName;

	@Setter
	@Getter
	@SchemaProperty(defaultValue = "true", order = 3)
	Boolean replaceOccurrence = true;

	@Setter
	@Getter
	@SchemaProperty(defaultValue = "false", order = 4)
	Boolean testValueAsPrefix = false;

	@Setter
	@Getter
	@SchemaProperty(defaultValue = "true", order = 6)
	Boolean replaceAllMatchingOccurrences = true;

	/**
	 * Creates a new priority translation rule.
	 */
	public FieldContentPriorityTranslateRule() {
	}

	/**
	 * Sets the translation array with priority order.
	 * 
	 * @param list the list of translations
	 */
	public void setTranslationArray(List<Translation> list) {
		this.translationArray = list;
		logger.debug(list);
	}

	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {
		List<Node> sourceNodes = metadata.getFieldNodes(testFieldName);
		// The historical rule suppresses values seen in the source, even after their removal.
		Set<String> existingValues = new HashSet<>();
		for (Node node : sourceNodes) {
			existingValues.add(MedatadaDOMHelper.fieldText(node));
		}

		boolean changed = false;
		boolean refreshSource = false;
		for (Translation translation : getTranslationArray()) {
			if (refreshSource) {
				// A previous entry may have written into the source, including through a wildcard.
				sourceNodes = metadata.getFieldNodes(testFieldName);
				refreshSource = false;
			}

			boolean matchFound = false;
			for (Node node : sourceNodes) {
				String value = MedatadaDOMHelper.fieldText(node);
				matchFound = testValueAsPrefix
						? value.startsWith(translation.getSearch()) : value.equals(translation.getSearch());

				if (matchFound && !existingValues.contains(translation.getReplace())) {
					if (replaceOccurrence) {
						metadata.removeNode(node);
					}
					metadata.addFieldOcurrence(writeFieldName, translation.getReplace());
					existingValues.add(translation.getReplace());
					refreshSource = true;
					changed = true;
				}
				if (!replaceAllMatchingOccurrences && matchFound) {
					break;
				}
			}
			// First-match mode stops even when the replacement already existed.
			if (!replaceAllMatchingOccurrences && matchFound) {
				break;
			}
		}
		return changed;
	}
}
