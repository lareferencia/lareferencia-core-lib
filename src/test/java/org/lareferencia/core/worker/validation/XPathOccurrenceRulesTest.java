package org.lareferencia.core.worker.validation;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.metadata.XOAIXPATHHelper;
import org.lareferencia.core.worker.validation.validator.*;
import org.lareferencia.core.worker.validation.transformer.*;
import org.lareferencia.core.worker.validation.xpath.*;

class XPathOccurrenceRulesTest {
    private static final String FIELD = "dc.title";
    private static final String XML = """
            <metadata><element name="dc"><element name="title">
            <field name="value">one</field><field name="value"/><field name="value"> </field>
            <field name="value">one</field><field name="value">two</field>
            </element></element></metadata>
            """;
    private final ObjectMapper json = new ObjectMapper();

    @Test void validatorsPreserveOccurrenceDiagnosticsAndQuantifiers() throws Exception {
        var length = new ContentLengthFieldContentValidatorRule();
        var newLength = new ContentLengthValidatorRuleXPath();
        length.setMinLength(2);
        newLength.setMinLength(2);
        compareValidation(length, newLength);
        var regex = new RegexFieldContentValidatorRule();
        var newRegex = new RegexContentValidatorRuleXPath();
        regex.setRegexString("one|two");
        newRegex.setRegexString("one|two");
        compareValidation(regex, newRegex);
        var vocabulary = new ControlledValueFieldContentValidatorRule();
        vocabulary.setControlledValues(java.util.List.of("one"));
        var xpathVocabulary = new ControlledValueValidatorRuleXPath();
        xpathVocabulary.setControlledValues(vocabulary.getControlledValues());
        compareValidation(vocabulary, xpathVocabulary);
    }

    private <T extends AbstractValidatorFieldContentRule & XPathSelectedRule> void compareValidation(
            AbstractValidatorFieldContentRule legacy, T modern) throws Exception {
        var record = new OAIRecordMetadata("fixture", XML);
        for (String field : new String[]{FIELD, "dc.missing"}) {
            legacy.setFieldname(field);
            modern.getSelector().setExpression(XOAIXPATHHelper.getXPATH(field));
            for (var quantifier : QuantifierValues.values()) {
                legacy.setQuantifier(quantifier);
                modern.setQuantifier(quantifier);
                var expected = legacy.validate(record);
                var actual = modern.validate(record);
                assertEquals(expected.getValid(), actual.getValid());
                assertEquals(json.valueToTree(expected.getResults()), json.valueToTree(actual.getResults()));
            }
        }
    }

    @Test void transformersProduceIdenticalXmlAndAreIdempotent() throws Exception {
        var duplicates = new RemoveDuplicateOccrsRule();
        duplicates.setFieldName(FIELD);
        compareCleanup(duplicates, new RemoveDuplicateOccurrencesRuleXPath());
        var empty = new RemoveEmptyOccrsRule();
        empty.setFieldName(FIELD);
        compareCleanup(empty, new RemoveEmptyOccurrencesRuleXPath());
        var first = new RemoveAllButFirstOccrRule();
        first.setFieldName(FIELD);
        compareCleanup(first, new RemoveAllButFirstOccurrencesRuleXPath());
    }

    private <T extends AbstractTransformerRule & XPathSelectedRule> void compareCleanup(
            AbstractTransformerRule legacy, T modern) throws Exception {
        modern.getSelector().setExpression(XOAIXPATHHelper.getXPATH(FIELD));
        var original = new OAIRecordMetadata("old", XML);
        var copy = new OAIRecordMetadata("new", XML);
        assertTrue(legacy.transform(null, null, original));
        assertTrue(modern.transform(null, null, copy));
        assertEquals(original.toString(), copy.toString());
        assertFalse(modern.transform(null, null, copy));
    }

    @Test void storesTheFlatXPathAndNamespacesAndRejectsContainersBeforeMutation() throws Exception {
        var rule = new RemoveEmptyOccurrencesRuleXPath();
        rule.getSelector().setExpression("//m:value | //m:group");
        rule.getSelector().setNamespaces(Map.of("m", "urn:fixture"));
        var stored = json.readTree(json.writeValueAsString(rule));
        assertFalse(stored.has("fieldName"));
        assertFalse(stored.has("selector"));
        assertEquals("urn:fixture", stored.at("/namespaces/m").asText());
        var restored = json.treeToValue(stored, AbstractTransformerRule.class);
        var metadata = new OAIRecordMetadata("record", "<m:root xmlns:m='urn:fixture'><m:value/><m:group><m:value/></m:group></m:root>");
        String before = metadata.toString();
        assertThrows(XPathRuleException.class, () -> restored.transform(null, null, metadata));
        assertEquals(before, metadata.toString());
    }
}
