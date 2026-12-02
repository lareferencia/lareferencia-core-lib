package org.lareferencia.core.worker.validation.validator;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.QuantifierValues;
import org.lareferencia.core.worker.validation.RuleSerializer;
import org.lareferencia.core.worker.validation.xpath.XPathRuleException;

class XPathValidatorRuleTest {
    private static final String XML = """
            <record xmlns="urn:catalog" type="book">
              <creator>Ann</creator><creator>Bob</creator><editor/>
            </record>
            """;

    private final XPathValidatorRule rule = new XPathValidatorRule();
    private final OAIRecordMetadata metadata = new OAIRecordMetadata("fixture", XML);

    XPathValidatorRuleTest() throws Exception {
        rule.setNamespaces(Map.of("c", "urn:catalog"));
        rule.setStoreOccurrences(true);
    }

    @Test void distinguishesFailedAssertionsAndInapplicableRules() {
        rule.setApplyWhen("/c:record/@type = 'book'");
        rule.setExpression("boolean(//c:creator[normalize-space(.)]) or (boolean(//c:editor[normalize-space(.)]))");
        var pass = rule.validate(metadata);
        assertTrue(pass.isApplicable());
        assertTrue(pass.getXPathEvaluation().condition());
        assertTrue(pass.getXPathEvaluation().booleanValue());
        assertTrue(pass.getValid());

        rule.setExpression("count(//c:creator) = 1");
        assertFalse(rule.validate(metadata).getValid());

        rule.setApplyWhen("/c:record/@type = 'thesis'");
        var skipped = rule.validate(metadata);
        assertFalse(skipped.isApplicable());
        assertTrue(skipped.getValid());
        assertFalse(skipped.getXPathEvaluation().condition());
        assertNull(skipped.getXPathEvaluation().booleanValue());
        assertNull(skipped.getXPathEvaluation().nodeCount());
        assertTrue(skipped.getResults().isEmpty());
    }

    @Test void countsSelectedNodesExactlyIncludingEmptyElementsAndAttributes() {
        rule.setMode("NODE_COUNT");
        rule.setExpression("//c:creator");
        var many = rule.validate(metadata);
        assertNull(many.getXPathEvaluation().condition());
        assertEquals(2, many.getXPathEvaluation().nodeCount());
        assertEquals(java.util.List.of("Ann", "Bob"), many.getXPathEvaluation().sample());
        assertTrue(many.getValid());

        rule.setQuantifier(QuantifierValues.ONE_ONLY);
        assertFalse(rule.validate(metadata).getValid());
        rule.setExpression("//c:editor");
        assertTrue(rule.validate(metadata).getValid());
        assertEquals(java.util.List.of(""), rule.validate(metadata).getXPathEvaluation().sample());
        rule.setExpression("//@type");
        assertEquals(java.util.List.of("book"), rule.validate(metadata).getXPathEvaluation().sample());
        rule.setQuantifier(QuantifierValues.ZERO_ONLY);
        rule.setExpression("//c:title");
        assertTrue(rule.validate(metadata).getValid());
        assertEquals(0, rule.validate(metadata).getXPathEvaluation().nodeCount());

        rule.setQuantifier(QuantifierValues.ALL);
        assertError("XPATH_INVALID_QUANTIFIER", "quantifier");
    }

    @Test void capsPreviewEvidenceWithoutChangingTheCount() throws Exception {
        String item = "<item>" + "x".repeat(200) + "</item>";
        var large = new OAIRecordMetadata("many", "<record>" + item.repeat(12) + "</record>");
        rule.setMode("NODE_COUNT");
        rule.setExpression("/record/item");
        var result = rule.validate(large).getXPathEvaluation();
        assertEquals(12, result.nodeCount());
        assertEquals(10, result.sample().size());
        assertTrue(result.sample().get(0).endsWith("…"));
        rule.setStoreOccurrences(false);
        assertTrue(rule.validate(large).getXPathEvaluation().sample().isEmpty());
    }

    @Test void rejectsImplicitConversionsInBothModesAndInTheCondition() {
        rule.setExpression("//c:creator");
        assertError("XPATH_RESULT_TYPE", "expression");
        rule.setExpression("false()");
        rule.setApplyWhen("count(//c:creator)");
        assertError("XPATH_RESULT_TYPE", "applyWhen");
        rule.setApplyWhen(null);
        rule.setMode("NODE_COUNT");
        assertError("XPATH_RESULT_TYPE", "expression");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "//*[", "boolean(//missing:title)", "$param", "true() or java:func()", "system-property('anything')"})
    void rejectsMalformedOrUnsupportedExpressionsBeforeProcessingRecords(String expression) {
        rule.setExpression(expression);
        assertError("XPATH_INVALID_EXPRESSION", "expression");
    }

    @Test void leavesLiteralTextUntouched() {
        rule.setExpression("contains('$variable and ext:f()', 'f()')");
        assertTrue(rule.validate(metadata).getValid());
    }

    @Test void rejectsUnusableBindingsAndUnsupportedModes() {
        rule.setExpression("true()");
        rule.setMode("COUNT");
        assertError("XPATH_INVALID_MODE", "mode");
        rule.setMode("BOOLEAN");
        for (String prefix : new String[] {"", "2lead", "bad:name", "xmlns", "xml"}) {
            rule.setNamespaces(Map.of(prefix, "urn:test"));
            assertError("XPATH_INVALID_NAMESPACE", "namespaces");
        }
        rule.setNamespaces(Map.of("test", "bad uri"));
        assertError("XPATH_INVALID_NAMESPACE", "namespaces");
    }

    @Test void roundTripsConfigurationWithoutPersistingRuntimeState() {
        rule.setExpression("boolean(/c:record)");
        assertTrue(rule.validate(metadata).getValid());
        var serializer = new RuleSerializer();
        String json = serializer.serializeValidatorToJsonString(rule);
        var restored = (XPathValidatorRule) serializer.deserializeValidatorFromJsonString(json);
        assertEquals(rule.getNamespaces(), restored.getNamespaces());
        assertEquals(rule.getExpression(), restored.getExpression());
        assertTrue(restored.validate(metadata).getValid());
        assertFalse(json.contains("evaluator"));
    }

    private void assertError(String code, String field) {
        XPathRuleException failure = assertThrows(XPathRuleException.class, rule::validateConfiguration);
        assertEquals(code, failure.getCode());
        assertEquals(field, failure.getField());
    }
}
