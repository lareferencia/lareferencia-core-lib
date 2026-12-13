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

package org.lareferencia.core.worker.validation.validator;

import java.util.ArrayList;
import java.util.List;

import org.lareferencia.core.worker.validation.AbstractValidatorFieldContentRule;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;

import lombok.Getter;
import lombok.Setter;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Validator rule that checks if field values are in a controlled vocabulary.
 * <p>
 * Validates that field content matches one of the predefined allowed values.
 * Useful for enforcing controlled vocabularies, taxonomies, or enumerated
 * lists.
 * </p>
 * 
 * @author LA Referencia Team
 * @see AbstractValidatorFieldContentRule
 */
@Getter
@Setter
@ValidatorRuleMeta(
        category = "vocabularies",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Elegí un campo XOAI e ingresá los términos aceptados. La comparación es exacta y distingue mayúsculas y minúsculas. El cuantificador determina cuántos valores del campo deben pertenecer a la lista.",
                    example = "Si dc.language.iso admite pt y en, un registro con pt y spa cumple «Uno o más» y falla con «Todos»."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Choose an XOAI field and enter the accepted terms. Matching is exact and case-sensitive. The quantifier determines how many values of the field must belong to the list.",
                    example = "If dc.language.iso allows pt and en, a record containing pt and spa passes “One or more” and fails “All”."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Escolha um campo XOAI e introduza os termos aceites. A comparação é exata e distingue maiúsculas de minúsculas. O quantificador determina quantos valores do campo devem pertencer à lista.",
                    example = "Se dc.language.iso admitir pt e en, um registo com pt e spa cumpre «Uma ou mais» e falha com «Todas».")
        })
public class ControlledValueFieldContentValidatorRule extends AbstractValidatorFieldContentRule {

	private static final int MAX_EXPECTED_LENGTH = 100;

	/**
	 * List of allowed values for field content validation.
	 */
	@SchemaProperty(type = "array", order = 2)
	protected List<String> controlledValues;

	/**
	 * Creates a new controlled value validator with an empty list of allowed
	 * values. Sets storeOccurrences=true because this rule benefits from 
	 * storing the actual values received for debugging vocabulary mismatches.
	 */
	public ControlledValueFieldContentValidatorRule() {
		super();
		this.controlledValues = new ArrayList<String>();
		this.storeOccurrences = true; // This rule needs occurrence details for debugging
	}

	/**
	 * Validates if the content matches one of the controlled values.
	 * 
	 * @param content the field content to validate
	 * @return validation result indicating if content is in the controlled list
	 */
	@Override
	public ContentValidatorResult validate(String content) {

		if (content == null) {
			return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.NULL_VALUE);
		}

		ContentValidatorResult result = new ContentValidatorResult();
		result.setReceivedValue(
				content.length() > MAX_EXPECTED_LENGTH ? content.substring(0, MAX_EXPECTED_LENGTH) + "..."
						: content);
		result.setValid(this.controlledValues.contains(content));
		return result;
	}

	@Override
	public String toString() {
		return "ControlledValueContentValidationRule [controlledValues=" + controlledValues + ", id=" + ruleId
				+ ", mandatory=" + mandatory + ", quantifier=" + quantifier + "]";
	}

}
