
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

import java.util.ArrayList;
import java.util.List;

import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.Translation;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.w3c.dom.Node;

/**
 * Transformation rule that translates multiple field names in bulk.
 * <p>
 * Applies a list of field name translations to the metadata.
 * </p>
 * 
 * @author LA Referencia Team
 */
@ValidatorRuleMeta(
        category = "mapping",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Configurá una lista de pares de campos XOAI. Para cada par, la regla mueve las ocurrencias del origen al destino. Revisá el orden si el destino de un par también aparece como origen de otro.",
                    example = "Usá dos pares para mover dc.creator.none a dc.contributor.author y dc.description.summary a dc.description.abstract en la misma regla."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Configure a list of XOAI field pairs. For each pair, the rule moves occurrences from source to destination. Check the order if one pair writes into another pair’s source.",
                    example = "Use two pairs to move dc.creator.none to dc.contributor.author and dc.description.summary to dc.description.abstract in one rule."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Configure uma lista de pares de campos XOAI. Para cada par, a regra move as ocorrências da origem para o destino. Verifique a ordem se o destino de um par também for a origem de outro.",
                    example = "Use dois pares para mover dc.creator.none para dc.contributor.author e dc.description.summary para dc.description.abstract na mesma regra.")
        })
public class FieldNameBulkTranslateRule extends AbstractTransformerRule {

	@Getter
	@Setter
	@SchemaProperty(order = 1)
	List<Translation> translationArray;

	/**
	 * Creates a new bulk field name translation rule with an empty translation
	 * list.
	 */
	public FieldNameBulkTranslateRule() {
		translationArray = new ArrayList<Translation>();
	}

	/**
	 * Transforms the record by translating field names according to the translation
	 * array.
	 * 
	 * @param record   the OAI record to transform
	 * @param metadata the metadata to transform
	 * @return true if any field name was translated, false otherwise
	 */
	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {

		boolean wasTransformed = false;

		for (Translation translation : translationArray) {

			// ciclo de reemplazo
			// recorre las ocurrencias del campo de nombre source creando instancias
			// con nombre target
			for (Node node : metadata.getFieldNodes(translation.getSearch())) {

				// Agrega instancia target con el contenido a reemplazar
				String occr = MedatadaDOMHelper.fieldText(node);
				metadata.addFieldOcurrence(translation.getReplace(), occr);

				// Remueve la actual
				metadata.removeNode(node);

				// si entra al ciclo al menos una vez entonces transformó
				wasTransformed = true;
			}
		}

		return wasTransformed;

	}

}
