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

import java.util.List;

import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.w3c.dom.Node;

import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.Getter;
import lombok.Setter;

/**
 * Transformer rule that removes all occurrences of a field except the first
 * one.
 * Useful for ensuring single-valued fields when duplicates exist.
 */
@ValidatorRuleMeta(
        category = "cleanup",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Elegí un campo XOAI del que solo se publicará una ocurrencia. Se conserva la primera en orden de documento y se retiran las siguientes, incluso si contienen valores diferentes.",
                    example = "En dc.date.available con 2021 y 2023 en ese orden, el resultado contiene únicamente 2021."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Choose an XOAI field for which only one occurrence should be published. The first in document order is kept and later occurrences are removed even if their values differ.",
                    example = "For dc.date.available containing 2021 followed by 2023, only 2021 remains."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Escolha um campo XOAI do qual se pretende publicar apenas uma ocorrência. Conserva-se a primeira na ordem do documento e retiram-se as seguintes, mesmo com valores diferentes.",
                    example = "Em dc.date.available com 2021 seguido de 2023, permanece apenas 2021.")
        })
public class RemoveAllButFirstOccrRule extends AbstractTransformerRule {

	/**
	 * Name of the metadata field to process, keeping only the first occurrence.
	 */
	@Setter
	@Getter
	@JsonProperty("fieldName")
	@SchemaProperty(order = 1)
	String fieldName;

	/**
	 * Constructs a new RemoveAllButFirstOccrRule instance.
	 */
	public RemoveAllButFirstOccrRule() {
	}

	/**
	 * Transforms the record by removing all but the first occurrence of the
	 * specified field.
	 *
	 * @param record   the OAI record being processed
	 * @param metadata the record's metadata containing the field to transform
	 * @return true if any occurrences were removed, false otherwise
	 */
	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {
		// getFieldNodes returns a snapshot in document order, safe to traverse during removal.
		List<Node> nodes = metadata.getFieldNodes(fieldName);
		for (int i = 1; i < nodes.size(); i++) {
			metadata.removeNode(nodes.get(i));
		}
		return nodes.size() > 1;
	}
}
