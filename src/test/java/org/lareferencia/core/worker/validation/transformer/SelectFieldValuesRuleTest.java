package org.lareferencia.core.worker.validation.transformer;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.worker.validation.RuleSerializer;

import static org.junit.jupiter.api.Assertions.*;

class SelectFieldValuesRuleTest {
    private SelectFieldValuesRule selector() {
        var rule = new SelectFieldValuesRule();
        rule.setSourceFieldName("dc.creator, dc.contributor");
        rule.setTargetFieldName("out.name");
        return rule;
    }

    @Test void firstUsableSourceWinsAndExistingOutputIsNeverOverwritten() throws Exception {
        var rule = selector();
        var input = new OAIRecordMetadata("id");
        input.addFieldOcurrence("dc.creator", " ");
        input.addFieldOcurrence("dc.contributor", "A");
        input.addFieldOcurrence("dc.contributor", "B");
        assertTrue(rule.transform(null, null, input));
        input.addFieldOcurrence("dc.creator", "C");
        assertFalse(rule.transform(null, null, input));
        assertEquals(List.of("A"), input.getFieldOcurrences("out.name"));
    }

    @Test void nestedInputIsEligibleButNestedWorkFieldsDoNotBlockTheDestination() throws Exception {
        var rule = selector();
        var input = new OAIRecordMetadata("id");
        input.addFieldOcurrence("dc.creator.es", "Final");
        input.addFieldOcurrence("out.name.raw", "Intermediate");
        assertTrue(rule.transform(null, null, input));
        assertEquals(List.of("Final"), input.getFieldOcurrences("out.name:value"));
        assertEquals(List.of("Intermediate"), input.getFieldOcurrences("out.name.raw"));
        assertFalse(rule.transform(null, null, input));
        rule.setTargetFieldName("out.name:label");
        assertTrue(rule.transform(null, null, input));
        assertFalse(rule.transform(null, null, input));
    }

    @Test void uniqueRejectsConflictsBeforeTryingAnotherSource() throws Exception {
        var rule = selector();
        rule.setSelection("unique");
        var input = new OAIRecordMetadata("id");
        input.addFieldOcurrence("dc.creator", "A");
        input.addFieldOcurrence("dc.creator", "B");
        input.addFieldOcurrence("dc.contributor", "C");
        assertFalse(rule.transform(null, null, input));
        rule.setAllowedField("out.allowed");
        assertFalse(rule.transform(null, null, input));
        input.addFieldOcurrence("out.allowed", "B");
        assertTrue(rule.transform(null, null, input));
        assertEquals(List.of("B"), input.getFieldOcurrences("out.name"));
    }

    @Test void fullMatchesSurviveSerializationAndDeduplicateAfterReplacement() throws Exception {
        var rule = selector();
        rule.setSelection("all");
        rule.setRegexSearch("(.*?)(?:#.*)?");
        rule.setRegexReplace("$1");
        rule.setLowercase(true);
        var serializer = new RuleSerializer();
        var copy = serializer.deserializeTransformerFromJsonString(serializer.serializeTransformerToJsonString(rule));
        var input = new OAIRecordMetadata("id");
        input.addFieldOcurrence("dc.creator", "Ana#123");
        input.addFieldOcurrence("dc.creator", "ANA#456");
        input.addFieldOcurrence("dc.creator", "Luis");
        assertTrue(copy.transform(null, null, input));
        assertEquals(List.of("ana", "luis"), input.getFieldOcurrences("out.name"));
    }

    @Test void originFilterRejectsInvalidHostsAndTagsOnlyTheWinningChoice() throws Exception {
        var rule = selector();
        rule.setUrlFilter("origin");
        rule.setTagField("out.reason");
        rule.setTagValue("origin");
        var input = new OAIRecordMetadata("id");
        input.addFieldOcurrence("dc.creator", "https://");
        input.addFieldOcurrence("dc.creator", "https://other.example/item");
        input.addFieldOcurrence("dc.creator", "https://repo.example/item");
        var network = new Network();
        network.setOriginURL("https://repo.example/oai");
        var snapshot = new SnapshotMetadata(1L);
        snapshot.setNetwork(network);
        assertFalse(rule.transform(null, null, input));
        assertTrue(input.getFieldOcurrences("out.reason").isEmpty());
        assertTrue(rule.transform(snapshot, null, input));
        assertEquals(List.of("https://repo.example/item"), input.getFieldOcurrences("out.name"));
        assertEquals(List.of("origin"), input.getFieldOcurrences("out.reason"));
    }
}
