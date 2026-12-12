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
import java.util.ArrayList;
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
 * Transformer rule that removes duplicate occurrences of vocabulary terms in a
 * metadata field,
 * keeping only the first occurrence according to vocabulary priority order.
 * Useful for normalizing controlled vocabulary fields that may contain repeated
 * values.
 */
@ValidatorRuleMeta(
        category = "cleanup",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Ingresá los términos en orden de preferencia. Entre las ocurrencias del campo que pertenecen al vocabulario se conserva una del término mejor situado. Las ocurrencias ajenas al vocabulario se mantienen.",
                    example = "Si la preferencia es doctoralThesis antes de thesis y el campo contiene thesis, Texto y doctoralThesis, se conservan Texto y doctoralThesis."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Enter the terms in preference order. Among field occurrences belonging to the vocabulary, the rule keeps one occurrence of the highest-ranked term present. Values outside the vocabulary are retained.",
                    example = "If doctoralThesis ranks above thesis and the field contains thesis, Texto and doctoralThesis, the result retains Texto and doctoralThesis."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Introduza os termos por ordem de preferência. Entre as ocorrências do vocabulário conserva-se uma ocorrência do termo presente com maior prioridade. Os valores que não constam do vocabulário são conservados.",
                    example = "Se doctoralThesis tiver prioridade sobre thesis e o campo contiver thesis, Texto e doctoralThesis, conservam-se Texto e doctoralThesis.")
        })
public class RemoveDuplicateVocabularyOccrsRule extends AbstractTransformerRule {

	/**
	 * Name of the metadata field to process for duplicate vocabulary removal.
	 */
	@Setter
	@Getter
	@JsonProperty("fieldName")
	@SchemaProperty(order = 1)
	String fieldName;

	/**
	 * Ordered list of vocabulary terms used for priority-based duplicate removal.
	 */
	@Setter
	@Getter
	@JsonProperty("vocabulary")
	@SchemaProperty(order = 2)
	protected List<String> vocabulary;

	/**
	 * Constructs a new RemoveDuplicateVocabularyOccrsRule with an empty vocabulary
	 * list.
	 */
	public RemoveDuplicateVocabularyOccrsRule() {
		vocabulary = new ArrayList<String>();
	}

	/**
	 * Transforms the record by removing duplicate vocabulary occurrences from the
	 * specified field,
	 * preserving only the first occurrence based on vocabulary order priority.
	 *
	 * @param record   the OAI record being processed
	 * @param metadata the record's metadata containing the field to transform
	 * @return true if any duplicate occurrences were removed, false otherwise
	 */
	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {
		Node preferred = null;
		int bestRank = Integer.MAX_VALUE;
		boolean removed = false;
		for (Node node : metadata.getFieldNodes(fieldName)) {
			int rank = vocabulary.indexOf(MedatadaDOMHelper.fieldText(node));
			if (rank < 0) {
				continue;
			}
			// A smaller index wins. Equal ranks keep the first occurrence in document order.
			if (rank < bestRank) {
				if (preferred != null) {
					metadata.removeNode(preferred);
					removed = true;
				}
				preferred = node;
				bestRank = rank;
			} else {
				metadata.removeNode(node);
				removed = true;
			}
		}
		return removed;
	}
}
