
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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Elegí si querés agregar el nombre del repositorio, los datos de la institución o ambos. Configurá los campos y prefijos para distinguir esos valores de otras fuentes. Los datos se toman de la red donde se cosechó el registro.",
                    example = "Con un repositorio llamado Biblioteca Aberta, el prefijo reponame: y el destino dc.source.none, se agrega reponame:Biblioteca Aberta."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Choose whether to add the repository name, the institution details or both. Configure destination fields and prefixes so those values can be distinguished from other sources. The values come from the network where the record was harvested.",
                    example = "With a repository named Biblioteca Aberta, prefix reponame: and destination dc.source.none, the rule adds reponame:Biblioteca Aberta."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Escolha se pretende acrescentar o nome do repositório, os dados da instituição ou ambos. Configure os campos e os prefixos para distinguir estes valores de outras fontes. Os dados provêm da rede onde o registo foi colhido.",
                    example = "Com um repositório chamado Biblioteca Aberta, o prefixo reponame: e o destino dc.source.none, é acrescentado reponame:Biblioteca Aberta.")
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
