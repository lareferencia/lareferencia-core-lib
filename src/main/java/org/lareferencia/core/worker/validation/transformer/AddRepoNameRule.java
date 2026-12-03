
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
import org.lareferencia.core.util.RepositoryNameHelper.NameWriter;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;

/**
 * Transformation rule that adds repository and institution names to metadata.
 * <p>
 * Enriches records with repository name, institution name, and institution
 * acronym fields. Can append or replace existing values with configured
 * prefixes.
 * </p>
 * 
 * @author LA Referencia Team
 * @see AbstractTransformerRule
 */
@ValidatorRuleMeta(
        category = "enrichment",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Elegí si querés añadir el nombre del repositorio, el de la institución o su acrónimo y configurá sus campos de destino."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Choose whether to add the repository name, institution name or acronym, and configure the destination fields."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Escolha se pretende adicionar o nome do repositório, o da instituição ou a sigla e configure os campos de destino.")
        })
public class AddRepoNameRule extends AbstractTransformerRule {

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "false", order = 1)
	private Boolean doRepoNameAppend = false;

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "false", order = 2)
	private Boolean doRepoNameReplace = false;

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "dc.source.none", order = 3)
	private String repoNameField = "dc.source.none";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "reponame:", order = 4)
	private String repoNamePrefix = "reponame:";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "false", order = 5)
	private Boolean doInstNameAppend = false;

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "false", order = 6)
	private Boolean doInstNameReplace = false;

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "dc.source.none", order = 7)
	private String instNameField = "dc.source.none";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "instname:", order = 8)
	private String instNamePrefix = "instname:";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "dc.source.none", order = 9)
	private String instAcronField = "dc.source.none";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "instacron:", order = 10)
	private String instAcronPrefix = "instacron:";

	/**
	 * Creates a new repository name addition rule.
	 */
	public AddRepoNameRule() {
	}

	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {

		NameWriter names = new NameWriter(metadata);
		if (doRepoNameAppend) {
			names.append(repoNameField, repoNamePrefix,
					snapshotMetadata.getNetwork().getName(), doRepoNameReplace);
		}

		if (doInstNameAppend) {
			names.append(instNameField, instNamePrefix,
					snapshotMetadata.getNetwork().getInstitutionName(), doInstNameReplace);
			names.append(instAcronField, instAcronPrefix,
					snapshotMetadata.getNetwork().getInstitutionAcronym(), doInstNameReplace);

		}

		// Enabled appends historically report a transformation even when all names were kept.
		return doInstNameAppend || doRepoNameAppend;
	}

}
