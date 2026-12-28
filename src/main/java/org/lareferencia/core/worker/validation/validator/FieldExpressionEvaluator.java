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

import com.fathzer.soft.javaluator.AbstractEvaluator;
import com.fathzer.soft.javaluator.BracketPair;
import com.fathzer.soft.javaluator.Operator;
import com.fathzer.soft.javaluator.Parameters;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.QuantifierValues;
import org.lareferencia.core.worker.validation.EvaluationStep;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Evaluator for field expressions with logical operators.
 * <p>
 * Supports AND, OR, NOT operators and pattern matching on metadata fields.
 * </p>
 * 
 * @author LA Referencia Team
 */
public class FieldExpressionEvaluator extends AbstractEvaluator<Boolean> {
	
	private static Logger logger = LogManager.getLogger(FieldExpressionEvaluator.class);


	/** The negate unary operator. */
	public final static Operator NEGATE = new Operator("NOT", 1, Operator.Associativity.RIGHT, 3);
	/** The logical AND operator. */
	private static final Operator AND = new Operator("AND", 2, Operator.Associativity.LEFT, 2);
	/** The logical OR operator. */
	public final static Operator OR = new Operator("OR", 2, Operator.Associativity.LEFT, 1);

	/**
	 * Pattern for matching field expressions with operators.
	 */
	public final static Pattern PATTERN = Pattern.compile("(.+)(==|=%)'(.*)'");
	
	/**
	 * Pattern for tokenizing expressions into components.
	 */
	public final static Pattern TOKENIZER_PATTERN = Pattern.compile("\\(|\\)|[^\\s']+?(==|=%)'[^']*'|[^\\s']+");

	private static final Parameters PARAMETERS;

	static {
		// Create the evaluator's parameters
		PARAMETERS = new Parameters();
		// Add the supported operators
		PARAMETERS.add(AND);
		PARAMETERS.add(OR);
		PARAMETERS.add(NEGATE);

		PARAMETERS.addExpressionBracket(BracketPair.PARENTHESES);
	}

	/**
	 * Quantifier for field matching.
	 */
	private final QuantifierValues quantifier;
    private CompiledFieldExpression compiled;

    /** Compile once per worker. Reject invalid regexes even if the field is absent from every record. */
    public static Predicate<OAIRecordMetadata> compileFilter(String expression) {
        var evaluator = new FieldExpressionEvaluator(QuantifierValues.ONE_OR_MORE);
        var prepared = evaluator.prepare(expression);
        if (prepared.regexError() != null) throw prepared.regexError();
        return metadata -> evaluator.evaluate(expression, metadata);
    }

	/**
	 * Creates an expression evaluator with the specified quantifier.
	 * 
	 * @param quantifier the quantifier for field matching
	 */
	public FieldExpressionEvaluator(QuantifierValues quantifier) {
		super(PARAMETERS);
		this.quantifier = quantifier;
	}

	/**
	 * List of validation results from the evaluation.
	 */
	@Getter
	List<ContentValidatorResult> evaluationResults;

    /** Validator drafts opt into strict compilation. Other callers keep their legacy expression grammar. */
    CompiledFieldExpression prepare(String expression) {
        if (compiled == null || !compiled.source().equals(expression)) {
            compiled = CompiledFieldExpression.compile(expression);
        }
        return compiled;
    }

	@Override
	public Boolean evaluate(String expression, Object evaluationContext) {
		if (compiled != null) prepare(expression);
		evaluationResults = new ArrayList<>();
		return super.evaluate(expression, evaluationContext);
	}

	@Override
	protected Boolean toValue(String literal, Object metadataObject) {

		FieldExpressionTrace trace = metadataObject instanceof FieldExpressionTrace preview ? preview : null;
        OAIRecordMetadata metadata = trace == null ? (OAIRecordMetadata) metadataObject : trace.metadata;

        if (compiled != null) {
            var comparison = compiled.comparisons().get(literal);
            return evaluateField(metadata, comparison.field(), comparison::matches, literal, trace);
        }

		Matcher matcher = PATTERN.matcher(literal);

		if (!matcher.matches()) {
			logger.error("Error en la expresión de regla: " + literal);
			return false;
		}

        String expected = matcher.group(3);
        return evaluateField(metadata, matcher.group(1), () -> "==".equals(matcher.group(2))
                ? expected::equals : Pattern.compile(expected).asMatchPredicate(), literal, null);
    }

    private boolean evaluateField(OAIRecordMetadata metadata, String field, Supplier<Predicate<String>> predicate,
            String literal, FieldExpressionTrace trace) {
        List<String> occurrences = metadata.getFieldOcurrences(field);
        int offset = evaluationResults.size();
        int matchCount = 0;
        if (occurrences.isEmpty()) {
            if (trace == null) {
                evaluationResults.add(ContentValidatorResult.diagnostic(false, ValidationDiagnostic.NO_OCCURRENCES));
            }
        } else {
            Predicate<String> matches = predicate.get();
            for (String value : occurrences) {
                boolean matched = matches.test(value);
                if (matched) matchCount++;
                if (trace != null) evaluationResults.add(new ContentValidatorResult(matched, value));
            }
        }
        boolean valid = quantifier.matchesExpressionOperand(matchCount, occurrences.size());
        if (trace != null) {
            trace.comparison(literal, valid, new EvaluationStep.Values(offset, occurrences.size(), matchCount, quantifier));
        }
        return valid;
    }

    @Override
    protected Boolean evaluate(Operator operator, Iterator<Boolean> operands, Object context) {
        boolean valid;
        if (operator == NEGATE) {
            valid = !operands.next();
        } else {
            boolean left = operands.next();
            boolean right = operands.next();
            valid = operator == AND ? left && right : left || right;
        }
        if (context instanceof FieldExpressionTrace trace) {
            trace.operator(operator.getSymbol(), operator.getOperandCount(), valid);
        }
        return valid;
    }

	@Override
	protected Iterator<String> tokenize(String expression) {
        if (compiled != null) return compiled.tokens().iterator();
        return TOKENIZER_PATTERN.matcher(expression).results().map(java.util.regex.MatchResult::group).iterator();
    }
}
