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
import java.util.HashSet;
import java.util.Set;

import lombok.Getter;
import lombok.Setter;

import org.lareferencia.core.worker.validation.validator.FieldExpressionEvaluator;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.QuantifierValues;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.w3c.dom.Node;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Transformation rule that conditionally adds field occurrences based on an
 * expression.
 * <p>
 * Evaluates a conditional expression against metadata and adds a field value if
 * true.
 * Can optionally remove duplicated occurrences after adding.
 * </p>
 * 
 * @author LA Referencia Team
 * @see AbstractTransformerRule
 */
@ValidatorRuleMeta(
        category = "enrichment",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Definí una condición sobre campos XOAI, el campo de destino y el valor que se agrega al cumplirse. La opción de quitar duplicados también limpia las repeticiones que ya existen en el destino.",
                    example = "Con dc.type.none=='book', destino dc.subject.none y valor Livro, un registro de tipo book recibe la materia Livro."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Set an XOAI field condition, a destination field and the value to add when the condition is true. Duplicate removal also cleans up repetitions already present in the destination.",
                    example = "With dc.type.none=='book', destination dc.subject.none and value Livro, a record of type book receives the subject Livro."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Defina uma condição sobre campos XOAI, o campo de destino e o valor a acrescentar quando a condição for verdadeira. A opção de remover duplicados também elimina repetições já existentes no destino.",
                    example = "Com dc.type.none=='book', destino dc.subject.none e valor Livro, um registo do tipo book recebe o assunto Livro.")
        })
public class FieldContentConditionalAddOccrRule extends AbstractTransformerRule {

	/** Expression evaluator for conditional logic. */
	FieldExpressionEvaluator evaluator;

	/** Name of the field to which the value will be added. */
	@Setter
	@Getter
	@JsonProperty("fieldName")
	@SchemaProperty(order = 1)
	String fieldName;

	/** Value to be added to the field when condition is met. */
	@Setter
	@Getter
	@JsonProperty("valueToAdd")
	@SchemaProperty(order = 2)
	String valueToAdd;

	/** Conditional expression to evaluate for adding the field occurrence. */
	@Setter
	@Getter
	@JsonProperty("conditionalExpression")
	@SchemaProperty(order = 3)
	private String conditionalExpression;

	/** Default quantifier for expression evaluation. */
	@JsonIgnore
	protected QuantifierValues quantifier = QuantifierValues.ONE_OR_MORE;

	/**
	 * Creates a new conditional add rule.
	 */
	public FieldContentConditionalAddOccrRule() {
		evaluator = new FieldExpressionEvaluator(this.quantifier);
	}

	/**
	 * Flag to remove duplicate occurrences after adding.
	 */
	@Setter
	@Getter
	@JsonProperty("removeDuplicatedOccurrences")
	@SchemaProperty(defaultValue = "false", order = 4)
	private Boolean removeDuplicatedOccurrences = false;

	/**
	 * Transforms a record by conditionally adding a field occurrence.
	 * <p>
	 * Evaluates the conditional expression and adds the specified value if true.
	 * Optionally removes duplicate occurrences after adding.
	 * </p>
	 * 
	 * @param record   the OAI record to transform
	 * @param metadata the record metadata to modify
	 * @return true if an occurrence was added or a duplicate was removed
	 */
	@Override
	public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {

        boolean add = evaluator.evaluate(conditionalExpression, metadata);
        boolean wasTransformed = false;
        if (Boolean.TRUE.equals(removeDuplicatedOccurrences)) {
            Set<String> seen = new HashSet<>();
            // getFieldNodes returns a snapshot; removing a node does not invalidate the iteration.
            for (Node node : metadata.getFieldNodes(fieldName)) {
                if (!seen.add(MedatadaDOMHelper.fieldText(node))) {
                    metadata.removeNode(node);
                    wasTransformed = true;
                }
            }
            add &= !seen.contains(valueToAdd);
        }
        if (add) {
            metadata.addFieldOcurrence(fieldName, valueToAdd);
            wasTransformed = true;
        }

		return wasTransformed;
	}

}
