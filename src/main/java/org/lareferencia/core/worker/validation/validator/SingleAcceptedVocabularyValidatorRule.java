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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.Set;
import java.util.StringJoiner;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Getter;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractValidatorRule;
import org.lareferencia.core.worker.validation.QuantifierValues;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.ValidatorRuleResult;

/**
 * Requires exactly one occurrence from the complete vocabulary, and requires
 * that term to be accepted by LA Referencia. Matching is exact, as in
 * ControlledValueFieldContentValidatorRule. Unrecognized values are ignored.
 * The inherited quantifier does not change this fixed cardinality policy.
 */
@Getter
@ValidatorRuleMeta(
        category = "vocabularies",
        fixedQuantifier = "ONE_ONLY",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Cargá el vocabulario completo y marcá los términos aceptados. Debe haber exactamente una ocurrencia del vocabulario y debe ser aceptada. Los términos de otros vocabularios pueden declararse para excluirlos de los diagnósticos.",
                    example = "Si book se acepta y article pertenece al mismo vocabulario, un único book cumple. Dos ocurrencias de book fallan aunque tengan el mismo texto."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Load the complete vocabulary and mark which terms are accepted. Exactly one vocabulary occurrence must be present and it must be accepted. Terms from other vocabularies can be listed to omit them from diagnostics.",
                    example = "If book is accepted and article belongs to the same vocabulary, a single book passes. Two occurrences of book fail even though their text is identical."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Carregue o vocabulário completo e assinale os termos aceites. Tem de existir exatamente uma ocorrência do vocabulário e esta tem de ser aceite. Pode indicar termos de outros vocabulários para os excluir dos diagnósticos.",
                    example = "Se book for aceite e article pertencer ao mesmo vocabulário, uma única ocorrência de book cumpre. Duas ocorrências de book falham mesmo tendo texto idêntico.")
        })
public class SingleAcceptedVocabularyValidatorRule extends AbstractValidatorRule {
    private static final int MAX_RESULT_TEXT_LENGTH = 255;

    @SchemaProperty(order = 1)
    private final String fieldname;

    @SchemaProperty(type = "array", order = 2)
    private final List<VocabularyTerm> vocabulary;

    @SchemaProperty(type = "array", order = 3)
    private final List<String> otherVocabularyValues;

    @JsonIgnore
    private final Set<String> ignoredValues;

    @JsonIgnore
    private final Map<String, Boolean> acceptedByValue;

    public SingleAcceptedVocabularyValidatorRule(String fieldname, List<VocabularyTerm> vocabulary) {
        this(fieldname, vocabulary, null);
    }

    @JsonCreator
    public SingleAcceptedVocabularyValidatorRule(@JsonProperty("fieldname") String fieldname,
                                                @JsonProperty("vocabulary") List<VocabularyTerm> vocabulary,
                                                @JsonProperty("otherVocabularyValues") List<String> otherVocabularyValues) {
        if (fieldname == null || fieldname.isBlank()) {
            throw new IllegalArgumentException("A metadata field is required");
        }
        if (vocabulary == null || vocabulary.isEmpty()) {
            throw new IllegalArgumentException("The complete vocabulary is required");
        }
        Map<String, Boolean> terms = new HashMap<>();
        for (VocabularyTerm term : vocabulary) {
            if (term == null || terms.putIfAbsent(term.getValue(), term.isAccepted()) != null) {
                throw new IllegalArgumentException("Vocabulary terms must be nonnull and unique");
            }
        }
        if (!terms.containsValue(true)) {
            throw new IllegalArgumentException("At least one vocabulary term must be accepted");
        }
        List<String> otherValues = otherVocabularyValues == null ? List.of() : otherVocabularyValues;
        Set<String> ignored = new HashSet<>();
        for (String value : otherValues) {
            if (value == null || value.isBlank() || !ignored.add(value)) {
                throw new IllegalArgumentException("Other vocabulary values must be nonblank and unique");
            }
            if (terms.containsKey(value)) {
                throw new IllegalArgumentException("A value cannot belong to both vocabulary collections");
            }
        }
        this.otherVocabularyValues = List.copyOf(otherValues);
        this.ignoredValues = Set.copyOf(ignored);
        this.fieldname = fieldname;
        this.vocabulary = List.copyOf(vocabulary);
        this.acceptedByValue = Map.copyOf(terms);
        this.quantifier = QuantifierValues.ONE_ONLY;
        this.storeOccurrences = true;
    }

    /** Long occurrences are excluded from diagnostics, never from validation. */
    private static boolean reportable(String value) {
        return value.codePointCount(0, value.length()) <= MAX_RESULT_TEXT_LENGTH;
    }

    @Override
    public ValidatorRuleResult validate(OAIRecordMetadata metadata) {
        List<String> occurrences = metadata.getFieldOcurrences(fieldname);
        int matches = 0;
        boolean accepted = false;
        StringJoiner report = new StringJoiner(" · ");
        for (String value : occurrences) {
            Boolean termAccepted = acceptedByValue.get(value);
            if (termAccepted != null) {
                // Repeated and long terms count even when the diagnostic omits their text.
                matches++;
                accepted = termAccepted;
                if (reportable(value)) report.add(value);
            }
        }
        boolean valid = matches == 1 && accepted;
        List<ContentValidatorResult> details = new ArrayList<>();
        if (matches > 0) {
            details.add(report.length() == 0
                    ? ContentValidatorResult.diagnostic(valid, ValidationDiagnostic.NO_REPORTABLE_VALUES)
                    : new ContentValidatorResult(valid, report.toString()));
        } else if (occurrences.isEmpty()) {
            details.add(ContentValidatorResult.diagnostic(false, ValidationDiagnostic.NO_OCCURRENCES));
        } else {
            // Only report unrecognized values when there are no vocabulary matches.
            boolean hasUnrecognizedValues = false;
            for (String value : occurrences) {
                if (ignoredValues.contains(value)) continue;
                hasUnrecognizedValues = true;
                if (reportable(value)) details.add(new ContentValidatorResult(false, value));
            }
            if (details.isEmpty()) {
                details.add(ContentValidatorResult.diagnostic(false, hasUnrecognizedValues
                        ? ValidationDiagnostic.NO_REPORTABLE_VALUES : ValidationDiagnostic.NO_VOCABULARY_OCCURRENCES));
            }
        }
        ValidatorRuleResult result = new ValidatorRuleResult();
        result.setRule(this);
        result.setResults(details);
        result.setValid(valid);
        return result;
    }
}
