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

import java.time.Year;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.lareferencia.core.worker.validation.AbstractValidatorFieldContentRule;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;

import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

/**
 * Validator rule that checks if year values are within a dynamic range.
 * <p>
 * Validates that extracted year values from field content fall within
 * configured lower and upper limits. Supports regex-based year extraction.
 * </p>
 * 
 * @author LA Referencia Team
 * @see AbstractValidatorFieldContentRule
 */
@ToString(exclude = { "pattern" })
@ValidatorRuleMeta(
        category = "values",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Configurá una expresión regular cuya primera coincidencia sea el año numérico. Indicá cuántos años hacia atrás y hacia adelante admite el perfil respecto del año actual. Los dos extremos se incluyen.",
                    example = "Con ^[0-9]{4}, 10 años hacia atrás y 1 hacia adelante, en 2030 se admitiría el intervalo 2020–2031. De 2024-06-15 se evalúa 2024."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Configure a regular expression whose first match is the numeric year. Set how many years before and after the current year the profile accepts. Both endpoints are included.",
                    example = "With ^[0-9]{4}, 10 years back and 1 year ahead, the range in 2030 would be 2020–2031. For 2024-06-15 the rule evaluates 2024."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Configure uma expressão regular cuja primeira correspondência seja o ano em algarismos. Indique quantos anos antes e depois do ano atual o perfil aceita. Os dois limites estão incluídos.",
                    example = "Com ^[0-9]{4}, 10 anos para trás e 1 para a frente, em 2030 o intervalo seria 2020–2031. Em 2024-06-15, a regra avalia o ano 2024.")
        })
public class DynamicYearRangeFieldContentValidatorRule extends AbstractValidatorFieldContentRule {

	/**
	 * Creates a new dynamic year range validator.
	 */
	public DynamicYearRangeFieldContentValidatorRule() {
		super();
		if (regexString != null)
			this.pattern = Pattern.compile(regexString);

	}

	private static final int MAX_EXPECTED_LENGTH = 255;
	private static final String DEFAULT_REGEX = "^([0-9]{3,4})";

	@Getter
	@SchemaProperty(uiType = "textarea", order = 2, defaultValue = "^([0-9]{3,4})")
	@JsonProperty("regexString")
	private String regexString = DEFAULT_REGEX;

	@Getter
	@Setter
	@SchemaProperty(order = 4, defaultValue = "2")
	@JsonProperty("upperLimit")
	private int upperLimit;

	@Getter
	@Setter
	@SchemaProperty(order = 3, defaultValue = "100")
	@JsonProperty("lowerLimit")
	private int lowerLimit;

	private Pattern pattern;
    private int referenceYear = Year.now().getValue();

    /** The same year is used for every record and for the run's fingerprint. */
    public void useReferenceYear(int year) {
        this.referenceYear = year;
    }

	/**
	 * Sets the regex string for year extraction.
	 * 
	 * @param reString the regex pattern
	 */
	public void setRegexString(String reString) {
		this.regexString = reString;
		this.pattern = Pattern.compile(reString);
	}

	@Override
	public ContentValidatorResult validate(String content) {

		if (content == null || content.isEmpty()) {
			return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.EMPTY_VALUE);
		}
		Matcher matcher = pattern.matcher(content);
		if (!matcher.find() || !StringUtils.isNumeric(matcher.group())) {
			return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.INVALID_YEAR);
		}

		int year;
		try {
			year = Integer.parseInt(matcher.group());
		} catch (NumberFormatException overflow) {
			return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.INVALID_YEAR);
		}
		int startYear = referenceYear - lowerLimit;
		int endYear = referenceYear + upperLimit;
		return new ContentValidatorResult(year >= startYear && year <= endYear, Integer.toString(year));
	}

}
