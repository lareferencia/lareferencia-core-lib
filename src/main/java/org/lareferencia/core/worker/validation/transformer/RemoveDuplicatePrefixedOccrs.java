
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

import lombok.Getter;
import lombok.Setter;

import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.util.RepositoryNameHelper;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;

/**
 * Transformer rule that removes duplicate occurrences with a specific prefix
 * from a metadata field.
 * Useful for cleaning repository names and other prefixed values that may
 * appear multiple times.
 */
@ValidatorRuleMeta(
        category = "cleanup",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Indicá el campo de procedencia y el prefijo, por ejemplo instname:, para conservar una sola ocurrencia con ese prefijo."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Set the provenance field and prefix, for example instname:, to keep one occurrence with that prefix."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Indique o campo de proveniência e o prefixo, por exemplo instname:, para conservar uma única ocorrência com esse prefixo.")
        })
public class RemoveDuplicatePrefixedOccrs extends AbstractTransformerRule {

	/**
	 * Name of the metadata field to remove duplicate prefixed values from.
	 * Defaults to "dc.source.none".
	 */
	@Getter
	@Setter
	@SchemaProperty(defaultValue = "dc.source.none", order = 1)
	private String fieldName = "dc.source.none";

	/**
	 * The prefix used to identify values to deduplicate.
	 * Defaults to "instname:".
	 */
	@Getter
	@Setter
	@SchemaProperty(defaultValue = "instname:", order = 2)
	private String prefix = "instname:";

	/**
	 * Constructs a new RemoveDuplicatePrefixedOccrs instance with default field and
	 * prefix.
	 */
	public RemoveDuplicatePrefixedOccrs() {
	}

	/**
	 * Transforms the record by removing duplicate occurrences of prefixed values
	 * from the specified field using RepositoryNameHelper.
	 *
	 * @param record   the OAI record being processed
	 * @param metadata the record's metadata containing the field to deduplicate
	 * @return true if any duplicates were removed, false otherwise
	 */
	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {
		return RepositoryNameHelper.removeDuplicates(metadata, fieldName, prefix);
	}

}
