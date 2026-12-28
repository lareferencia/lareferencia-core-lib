package org.lareferencia.core.worker.validation;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.transformer.FieldContentTranslateRule;
import org.lareferencia.core.worker.validation.transformer.FieldNameTranslateRule;
import org.lareferencia.core.worker.validation.transformer.RemoveEmptyOccrsRule;
import org.lareferencia.core.worker.validation.validator.FieldExpressionEvaluator;
import org.lareferencia.core.worker.validation.validator.RegexFieldContentValidatorRule;

class XoaiFieldSelectionTest {
    private static final String XML = """
            <metadata xmlns="urn:xoai"><element name="dc">
              <element name="title">
                <element name="es"><field name="value">A</field></element>
                <field name="value">B</field><field name="language">en</field>
                <element name="alternative"><element name="en">
                  <field name="value">A</field><field name="value"/><field name="language">en</field>
                </element></element>
              </element>
              <element name="title"><field name="value">C</field></element>
              <element name="creator"><field name="value">D</field></element>
            </element></metadata>
            """;

    @Test
    void implicitValuesIncludeDescendantsInDocumentOrderWithoutDeduplication() throws Exception {
        var metadata = new OAIRecordMetadata("fixture", XML);
        assertEquals(List.of("A", "B", "A", "C"), metadata.getFieldOcurrences("dc.title"));
        assertEquals(List.of("B", "C"), metadata.getFieldOcurrences("dc.title:value"));
        assertEquals(List.of("A", "A"), metadata.getFieldOcurrences("dc.title.*"));
        assertEquals(List.of("en"), metadata.getFieldOcurrences("dc.title:language"));
        assertEquals(List.of("en"), metadata.getFieldOcurrences("dc.title.*:language"));
        assertTrue(metadata.getFieldOcurrences("dc.*.alternative").isEmpty());
        assertEquals(2, metadata.getFieldNodesByXPath("//*[local-name()='element' and @name='title']"
                + "/*[local-name()='field' and @name='value']").size());
    }

    @Test
    void validatorsAndIndexFiltersSeeNestedValuesAndRespectExactPaths() throws Exception {
        var metadata = new OAIRecordMetadata("fixture", XML);
        var rule = new RegexFieldContentValidatorRule();
        rule.setFieldname("dc.title.alternative");
        rule.setRegexString("A");
        rule.setQuantifier(QuantifierValues.ONE_OR_MORE);
        assertTrue(rule.validate(metadata).getValid());
        rule.setFieldname("dc.title.alternative:value");
        assertFalse(rule.validate(metadata).getValid());
        assertTrue(FieldExpressionEvaluator.compileFilter("dc.title=='A'").test(metadata));
        assertFalse(FieldExpressionEvaluator.compileFilter("dc.title:value=='A'").test(metadata));
    }

    @Test
    void replacementStillEditsOnlyTheFirstSelectedValueAndRemovalRespectsScope() throws Exception {
        var metadata = new OAIRecordMetadata("fixture", XML);
        metadata.replaceFieldOcurrence("dc.title", "first");
        assertEquals(List.of("first"), metadata.getFieldOcurrences("dc.title.es:value"));
        metadata.removeFieldOcurrence("dc.title:value");
        assertEquals(List.of("first", "A"), metadata.getFieldOcurrences("dc.title"));
        metadata.removeFieldOcurrence("dc.title");
        assertTrue(metadata.getFieldNodesIncludingEmpty("dc.title").isEmpty());
        assertEquals(List.of("en"), metadata.getFieldOcurrences("dc.title.alternative.en:language"));
        assertEquals(List.of("D"), metadata.getFieldOcurrences("dc.creator"));
    }

    @Test
    void emptyCleanupUsesTheSameSelectionAsContentRules() throws Exception {
        var metadata = new OAIRecordMetadata("fixture", XML);
        var cleanup = new RemoveEmptyOccrsRule();
        cleanup.setFieldName("dc.title:value");
        assertFalse(cleanup.transform(null, null, metadata));
        cleanup.setFieldName("dc.title");
        assertTrue(cleanup.transform(null, null, metadata));
        assertEquals(4, metadata.getFieldNodesIncludingEmpty("dc.title").size());
    }

    @Test
    void translationReplacesOnlyMatchingSourcesAndKeepsTheDestinationScope() throws Exception {
        var metadata = new OAIRecordMetadata("fixture");
        metadata.addFieldOcurrence("dc.type.driver.es", "article");
        metadata.addFieldOcurrence("dc.type.driver", "book");
        metadata.addFieldOcurrence("output.raw", "Artículo");
        var rule = new FieldContentTranslateRule();
        rule.setTestFieldName("dc.type.driver");
        rule.setWriteFieldName("output");
        rule.setTranslationArray(List.of(new Translation("article", "Artículo")));
        rule.setReplaceOccurrence(true);
        assertTrue(rule.transform(null, null, metadata));
        assertEquals(List.of("book"), metadata.getFieldOcurrences("dc.type.driver"));
        assertEquals(List.of("Artículo"), metadata.getFieldOcurrences("output:value"));
        assertEquals(List.of("Artículo"), metadata.getFieldOcurrences("output.raw"));
    }

    @Test
    void movesNestedAuthorsToTheExactDestinationEvenIfItAlreadyHasChildren() throws Exception {
        var metadata = new OAIRecordMetadata("fixture");
        metadata.addFieldOcurrence("dc.contributor.author", "First");
        metadata.addFieldOcurrence("dc.contributor.author.none", "Second");
        metadata.addFieldOcurrence("dc.contributor.advisor", "Advisor");
        metadata.addFieldOcurrence("dc.creator.none.es", "First");
        assertFalse(metadata.containsFieldValue("dc.creator.none", "First"));
        var move = new FieldNameTranslateRule();
        move.setSourceFieldName("dc.contributor.author");
        move.setTargetFieldName("dc.creator.none");
        assertTrue(move.transform(null, null, metadata));
        assertEquals(List.of("Advisor"), metadata.getFieldOcurrences("dc.contributor"));
        assertEquals(List.of("First", "Second"), metadata.getFieldOcurrences("dc.creator.none:value"));
        assertEquals(List.of("First"), metadata.getFieldOcurrences("dc.creator.none.es"));
    }
}
