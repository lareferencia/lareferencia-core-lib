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
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.AbstractValidatorRule;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleResult;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;
import org.w3c.dom.Node;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeInfo.As;

import lombok.Getter;
import lombok.Setter;

/**
 * Validator rule that conditionally checks for the existence of nodes based on
 * an XPath expression.
 * Validates that nodes matching the expression exist or don't exist depending
 * on configuration.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.CLASS, include = As.PROPERTY, property = "@class")
@ValidatorRuleMeta(
        category = "conditions",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Seleccioná con XPath los elementos de valor del XML. La regla cuenta los elementos cuyo primer hijo es un nodo de texto y compara el total con el cuantificador. Un elemento sin hijos no aporta una ocurrencia.",
                    example = "Usá //*[@name='title']//*[@name='value'] con «Exactamente uno». Un valor de título con texto cumple. Dos valores de título con texto hacen fallar la regla."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select XML value elements with XPath. The rule counts elements whose first child is a text node and compares the total with the quantifier. An element with no children contributes no occurrence.",
                    example = "Use //*[@name='title']//*[@name='value'] with “Exactly one”. One title value containing text passes. Two title values containing text make the rule fail."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Selecione com XPath os elementos de valor do XML. A regra conta os elementos cujo primeiro filho é um nó de texto e compara o total com o quantificador. Um elemento sem filhos não conta como ocorrência.",
                    example = "Use //*[@name='title']//*[@name='value'] com «Exatamente uma». O registo cumpre se tiver um único valor de título com texto. Com dois, a regra falha.")
        })
public class NodeOccursConditionalValidatorRule extends AbstractValidatorRule {

    private static Logger logger = LogManager.getLogger(NodeOccursConditionalValidatorRule.class);

    /**
     * Constructs a new node occurs conditional validator rule.
     */
    public NodeOccursConditionalValidatorRule() {
        super();
    }

    /**
     * The XPath expression used to find nodes for validation.
     */
    @Getter
    @SchemaProperty(uiType = "textarea", order = 1)
    @JsonProperty("xpathExpression")
    String sourceXPathExpression;

    /**
     * Sets the XPath expression to evaluate for node existence validation.
     * 
     * @param xpathExpression the XPath expression to use
     */
    public void setSourceXPathExpression(String xpathExpression) {
        this.sourceXPathExpression = xpathExpression;
        // regexPredicate = Pattern.compile(regexPattern).asPredicate();
    }

    /**
     * Validates the metadata by checking for node occurrences matching the XPath
     * expression.
     * <p>
     * Evaluates whether the number of matching nodes satisfies the configured
     * quantifier
     * (ONE_ONLY, ONE_OR_MORE, ZERO_OR_MORE, ZERO_ONLY, or ALL).
     * </p>
     * 
     * @param metadata the record metadata to validate
     * @return the validation result with occurrence details
     */
    public ValidatorRuleResult validate(OAIRecordMetadata metadata) {
        ValidatorRuleResult result = new ValidatorRuleResult();

        List<ContentValidatorResult> results = new ArrayList<ContentValidatorResult>();

        List<Node> nodes = metadata.getFieldNodesByXPath(this.getSourceXPathExpression());

        for (Node node : nodes) {

            ContentValidatorResult occurrenceResult = new ContentValidatorResult();
            occurrenceResult.setReceivedValue(node.getNodeName());
            occurrenceResult.setValid(true);
            results.add(occurrenceResult);
        }

        // SI NO HAY OCCRS LO INDICA COMO UN VALOR DE RESULTADO
        if (nodes.isEmpty()) {
            results.add(ContentValidatorResult.diagnostic(false, ValidationDiagnostic.NO_OCCURRENCES));
        }

        result.setRule(this);
        result.setResults(results);
        result.setValid(quantifier.matchesSelectedNodes(nodes.size()));
        return result;

    }

}
