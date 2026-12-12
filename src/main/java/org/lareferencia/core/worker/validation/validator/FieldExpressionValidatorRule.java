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

import org.lareferencia.core.worker.validation.RuleConfigurationException;
import org.lareferencia.core.worker.validation.QuantifierValues;
import org.lareferencia.core.worker.validation.ExplainsValidation;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractValidatorRule;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleResult;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeInfo.As;

import lombok.Getter;
import lombok.Setter;

/**
 * La clase abstracta BaseContentVRule implementa los mecanismos comunes para la
 * evaluación de contenidos de distintas ocurrencias de un mismo metadato.
 * 
 * @author lmatas
 * 
 */

@Getter
@Setter
@JsonTypeInfo(use = JsonTypeInfo.Id.CLASS, include = As.PROPERTY, property = "@class")
@ValidatorRuleMeta(
        category = "conditions",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Compará valores de campos XOAI con == para texto exacto o =% para una expresión regular que abarque todo el valor. Escribí cada valor entre comillas simples ('). El cuantificador se aplica a cada comparación antes de combinar sus resultados con AND, OR, NOT y paréntesis.",
                    example = "dc.title.none=%'.+' AND (dc.contributor.author=%'.+' OR dc.contributor.editor=%'.+')\nCon «Uno o más», un título y un editor bastan. En «Cómo se evaluó» podés ver qué encontró cada rama."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Compare XOAI field values with == for an exact string or =% for a regular expression matching the entire value. Enclose values in single quotes. The quantifier applies to each comparison before the results are combined using AND, OR and NOT. Use parentheses to group comparisons.",
                    example = "dc.title.none=%'.+' AND (dc.contributor.author=%'.+' OR dc.contributor.editor=%'.+')\nWith “One or more”, a title and an editor suffice. Open “How it was evaluated” to see the values in each branch."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Compare valores de campos XOAI com == para texto exato ou =% para uma expressão regular que abranja todo o valor. Delimite os valores com plicas ('). O quantificador aplica-se a cada comparação antes de combinar os resultados com AND, OR, NOT e parênteses.",
                    example = "dc.title.none=%'.+' AND (dc.contributor.author=%'.+' OR dc.contributor.editor=%'.+')\nCom «Uma ou mais», bastam um título e um editor. Abra «Como foi avaliada» para ver os valores de cada ramo.")
        })
public class FieldExpressionValidatorRule extends AbstractValidatorRule implements ExplainsValidation {

	private static Logger logger = LogManager.getLogger(FieldExpressionValidatorRule.class);

	@SchemaProperty(uiType = "textarea", order = 1, required = true)
	@JsonProperty("expression")
	private String expression;

	/**
	 * Evaluator for processing field expressions.
	 */
	FieldExpressionEvaluator evaluator;

	/**
	 * Creates a new field expression validator rule.
	 */
	public FieldExpressionValidatorRule() {
		evaluator = new FieldExpressionEvaluator(this.quantifier);
	}

	@Override
	public synchronized void setQuantifier(QuantifierValues quantifier) {
		super.setQuantifier(quantifier);
		evaluator = new FieldExpressionEvaluator(quantifier);
	}

    public synchronized void setExpression(String expression) {
        this.expression = expression;
    }

    @Override
    public synchronized void validateConfiguration() {
        var prepared = evaluator.prepare(expression);
        if (prepared.regexError() != null) throw prepared.regexError();
    }

	/**
	 * Validates the metadata against the configured expression.
	 * 
	 * @param metadata the metadata to validate
	 * @return the validation result
	 */
	public synchronized ValidatorRuleResult validate(OAIRecordMetadata metadata) {

        evaluator.prepare(expression);
        boolean valid = false;
        try {
            valid = evaluator.evaluate(expression, metadata);
        } catch (RuleConfigurationException invalid) {
            throw invalid;
        } catch (Exception | StackOverflowError e) {
            logger.error("Error evaluating expression {} for {}", expression, metadata.getIdentifier(), e);
        }
        return result(valid);
    }

    @Override
    public synchronized Preview explain(OAIRecordMetadata metadata) {
        validateConfiguration();
        var trace = new FieldExpressionTrace(metadata);
        boolean valid = evaluator.evaluate(expression, trace);
        return new Preview(result(valid), trace.root());
    }

    private ValidatorRuleResult result(boolean valid) {
        return new ValidatorRuleResult(this, valid, evaluator.getEvaluationResults());
    }
}
