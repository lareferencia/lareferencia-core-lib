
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

import java.util.regex.Pattern;

import lombok.Getter;
import lombok.Setter;

import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.w3c.dom.Node;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Transformation rule that removes whitespace from field values.
 * <p>
 * Removes whitespace anywhere in the field value.
 * </p>
 * 
 * @author LA Referencia Team
 * @see AbstractTransformerRule
 */
@ValidatorRuleMeta(
        category = "cleanup",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Indicá el campo XOAI que contiene valores con espacios indeseados. La regla quita los espacios internos y los de los extremos. Es útil para identificadores que se escriben sin espacios.",
                    example = "En dc.identifier.isbn, «978 1 234» pasa a «9781234»."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Choose the XOAI field containing unwanted whitespace. Whitespace is removed both inside each value and at its ends. Use this for identifiers that should contain no spaces.",
                    example = "In dc.identifier.isbn, “978 1 234” becomes “9781234”."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Indique o campo XOAI que contém espaços indesejados. A regra remove os espaços no início, no fim e no interior de cada valor. Use-a em identificadores que se escrevem sem espaços.",
                    example = "Em dc.identifier.isbn, «978 1 234» passa a «9781234».")
        })
public class FieldContentRemoveWhiteSpacesTranslateRule extends AbstractTransformerRule {

    /**
     * Name of the field to process for removing whitespace.
     */
    @Setter
    @Getter
    @JsonProperty("fieldName")
    @SchemaProperty(order = 1)
    String fieldName;

    /**
     * Constructs a new field content whitespace removal rule.
     */
    public FieldContentRemoveWhiteSpacesTranslateRule() {
        super();
    }

    @Override
    public String toString() {
        return "FieldContentRemoveWhiteSpacesTranslateRule [fieldName=" + fieldName + "]";
    }

    // Keep the original Java \s character class, including whitespace inside identifiers.
    private static final Pattern WHITESPACE = Pattern.compile("\\s");

    @Override
    public boolean transform(SnapshotMetadata snapshotMetadata, IOAIRecord record, OAIRecordMetadata metadata) {
        boolean wasTransformed = false;
        for (Node node : metadata.getFieldNodes(fieldName)) {
            // Whitespace removal is independent for each text or CDATA fragment.
            for (Node part = node.getFirstChild(); part != null; part = part.getNextSibling()) {
                if (part.getNodeType() != Node.TEXT_NODE && part.getNodeType() != Node.CDATA_SECTION_NODE) continue;
                String original = part.getNodeValue();
                String cleaned = WHITESPACE.matcher(original).replaceAll("");
                if (!cleaned.equals(original)) {
                    part.setNodeValue(cleaned);
                    wasTransformed = true;
                }
            }
        }
        return wasTransformed;
    }

}
