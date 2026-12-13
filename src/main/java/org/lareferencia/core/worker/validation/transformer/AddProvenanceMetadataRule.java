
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

import java.util.Map;

import org.lareferencia.core.domain.Network;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.ValidationException;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;

/**
 * Transformation rule that adds provenance metadata to records.
 * <p>
 * This rule enriches metadata records with information about their source
 * repository
 * and institution. It extracts data from the {@link Network} configuration and
 * adds
 * standardized provenance fields to the metadata.
 * <p>
 * Added fields include:
 * </p>
 * <ul>
 * <li>Repository type, URL, and base OAI-PMH URL</li>
 * <li>Institution type and URL</li>
 * <li>Responsible party information</li>
 * <li>Additional network attributes</li>
 * </ul>
 * 
 * @author LA Referencia Team
 * @see AbstractTransformerRule
 * @see Network
 */
@ValidatorRuleMeta(
        category = "enrichment",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Elegí los campos que recibirán los datos de procedencia de la red y de la cosecha. El nombre del repositorio, el correo de contacto y el identificador OAI-PMH se reemplazan en sus destinos. Otros datos, como el país, se agregan en cada ejecución.",
                    example = "Si la red tiene el atributo country con valor PT y usás el destino predeterminado repository:country, la transformación agrega PT a ese campo."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Choose the destination fields for provenance metadata from the network and harvest. The repository name, contact email and OAI-PMH identifier replace the contents of their destinations. Other data, such as the country, are appended on each run.",
                    example = "If the network attribute country is PT and the default destination is repository:country, the transformation adds PT to that field."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Indique os campos de destino dos dados de proveniência da rede e da colheita. O nome do repositório, o endereço de contacto e o identificador OAI-PMH substituem o conteúdo dos respetivos destinos. Outros dados, como o país, são acrescentados em cada execução.",
                    example = "Se a rede tiver o atributo country com o valor PT e usar o destino predefinido repository:country, a transformação acrescenta PT a esse campo.")
        })
public class AddProvenanceMetadataRule extends AbstractTransformerRule {

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:repositoryType", order = 1)
	private String repoTypeField = "repository:repositoryType";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:repositoryURL", order = 2)
	private String repoUrlField = "repository:repositoryURL";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:institutionType", order = 3)
	private String instTypeField = "repository:institutionType";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:institutionURL", order = 4)
	private String instUrlField = "repository:institutionURL";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:baseURL", order = 5)
	private String oaiUrlField = "repository:baseURL";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository.responsible", order = 6)
	private String lastFirstResponsibleField = "repository.responsible";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:responsibleCharge", order = 7)
	private String responsibleChargeField = "repository:responsibleCharge";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:mail", order = 8)
	private String contactEmailField = "repository:mail";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:country", order = 9)
	private String countryField = "repository:country";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:city", order = 10)
	private String cityField = "repository:city";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:phone", order = 11)
	private String phoneField = "repository:phone";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:software", order = 12)
	private String softwareField = "repository:software";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:journalTitle", order = 13)
	private String journalTitleField = "repository:journalTitle";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:DOI", order = 14)
	private String doiField = "repository:DOI";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:ISSN", order = 15)
	private String issnField = "repository:ISSN";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:ISSN_L", order = 16)
	private String issnLField = "repository:ISSN_L";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:repositoryID", order = 17)
	private String repoIdField = "repository:repositoryID";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:name", order = 18)
	private String repoNameField = "repository:name";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:harvestDate", order = 19)
	private String harvestDateField = "repository:harvestDate";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "repository:altered", order = 20)
	private String statusField = "repository:altered";

	@Getter
	@Setter
	@SchemaProperty(defaultValue = "others:identifier", order = 21)
	private String oaiIdentifierField = "others:identifier";

	/**
	 * Creates a new provenance metadata rule.
	 */
	public AddProvenanceMetadataRule() {
	}

	/**
	 * Retrieves a field value from the attributes map.
	 * 
	 * @param attributes the attribute map
	 * @param fieldName  the field name to retrieve
	 * @return the field value as string, or an empty string for missing and null attributes
	 */
	private String getField(Map<String, Object> attributes, String fieldName) {

		// Missing and null attributes still publish an empty field in the record.
		Object value = attributes.get(fieldName);
		return value == null ? "" : value.toString();
	}

	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata)
			throws ValidationException {

		// Only these three fields are replaced. The other fields append on every run.
		metadata.removeFieldOcurrence(repoNameField);
		metadata.removeFieldOcurrence(contactEmailField);
		metadata.removeFieldOcurrence(oaiIdentifierField);

		try {
			SnapshotMetadata.NetworkInfo network = snapshotMetadata.getNetwork();
			Map<String, Object> attributes = network.getAttributes();

			metadata.addFieldOcurrence(repoTypeField, getField(attributes, "source_type"));
			metadata.addFieldOcurrence(repoUrlField, getField(attributes, "source_url"));
			metadata.addFieldOcurrence(instTypeField, getField(attributes, "institution_type"));
			metadata.addFieldOcurrence(instUrlField, getField(attributes, "institution_url"));
			metadata.addFieldOcurrence(oaiUrlField, getField(attributes, "oai_url"));
			metadata.addFieldOcurrence(contactEmailField, getField(attributes, "contact_email"));
			metadata.addFieldOcurrence(countryField, getField(attributes, "country"));
			metadata.addFieldOcurrence(doiField, getField(attributes, "doi"));
			metadata.addFieldOcurrence(issnField, getField(attributes, "issn"));
			metadata.addFieldOcurrence(issnLField, getField(attributes, "issn_l"));

			metadata.addFieldOcurrence(oaiIdentifierField, metadata.getIdentifier());

			String idWithPrefix = "opendoar:" + getField(attributes, "repository_id");

			metadata.addFieldOcurrence(repoIdField, idWithPrefix);
			metadata.addFieldOcurrence(harvestDateField, record.getDatestamp().toString());
			metadata.addFieldOcurrence(repoNameField, network.getName() + " - "
					+ network.getInstitutionName());
		} catch (Exception e) {
			throw new ValidationException(
					"An exception occured during AddProvenaceMedatada Transformation:" + e.getMessage());
		}

		return true;
	}
}
