package org.lareferencia.core.worker.validation.transformer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lareferencia.core.repository.catalog.OAIRecord;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.worker.validation.SQLiteEnrichmentEdition;
import java.nio.file.*;
import java.sql.DriverManager;
import java.util.List;
import org.lareferencia.core.worker.validation.RuleSerializer;
import org.lareferencia.core.worker.validation.ValidatorRuleSchemaService;
import org.springframework.context.support.StaticMessageSource;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.Locale;
import static org.junit.jupiter.api.Assertions.*;

class ImportEnrichmentsTest {
    @TempDir Path dir;

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "\"mappings\": []",
            "\"groups\": null",
            "\"fields\":[{\"producer\":\"rights\",\"source\":\"dc.rights.license_l1\",\"property\":\"value\"}]",
            "\"mappings\": [], \"groups\": []",
            "\"fields\": [{\"source\": \"dc.subject.area\", \"producer\": \"ford\"}], \"mappings\": []"
    })
    void rejectsObsoletePropertiesEvenInMixedConfigurations(String properties) {
        String json = """
            {"@class":"org.lareferencia.core.worker.validation.transformer.ImportEnrichments",
             "filename":"edition.sqlite",%s}
            """.formatted(properties);
        var error = assertThrows(org.lareferencia.core.worker.validation.RuleConfigurationException.class,
                () -> new RuleSerializer().deserializeTransformerFromJsonString(json, "Regional", "Add subjects"));
        assertEquals("ENRICHMENT_LEGACY_FORMAT", error.getCode());
        assertEquals("Regional", error.getParameters().get("profile"));
        assertEquals("Add subjects", error.getParameters().get("rule"));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.NullAndEmptySource
    @org.junit.jupiter.params.provider.ValueSource(strings = {"  "})
    void requiresAnExplicitProducerForEveryField(String producer) {
        var field = new ImportEnrichments.EnrichmentField();
        field.setSource("dc.subject.area");
        field.setProducer(producer);
        var rule = new ImportEnrichments();
        rule.setFilename("edition.sqlite");
        rule.setFields(List.of(field));
        assertThrows(IllegalArgumentException.class, rule::validateConfiguration);
    }

    @Test void publishesAnOptionalNumericConditionInTheFieldSchema() {
        var schemas = new ValidatorRuleSchemaService();
        ReflectionTestUtils.setField(schemas, "messageSource", new StaticMessageSource());
        schemas.init();
        var definition = schemas.getSchemaForClass(ImportEnrichments.class.getName(), Locale.ROOT);
        assertNotNull(definition);
        var schema = new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(definition.getSchema());
        assertEquals("enrichment-field-rows", schema.path("x-editor-template").asText());
        assertEquals("enrichment-sqlite", schema.path("x-editor-suggestions").asText());
        var field = schema.at("/properties/fields/items");
        assertFalse(field.path("properties").has("property"));
        var condition = field.at("/properties/condition");
        assertEquals("object", condition.path("type").asText());
        assertEquals("number", condition.at("/properties/threshold/type").asText());
        assertEquals("gte", condition.at("/properties/operator/oneOf/0/const").asText());
        assertFalse(field.path("required").toString().contains("condition"));
    }

    @Test void comparesNumericThresholdInclusively() throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var condition = new ImportEnrichments.Condition("probability", "gte", json.readTree("0.70"));
        assertTrue(condition.matches(json.readTree("0.70")));
        assertFalse(condition.matches(json.readTree("0.6999")));
        assertFalse(condition.matches(json.readTree("null")));
    }

    @Test void rejectsPathsAndNonliteralDestinationsOnDeserialization() {
        String config = """
            {"@class":"org.lareferencia.core.worker.validation.transformer.ImportEnrichments",
             "filename":"FILE","fields":[{"producer":"ods","source":"dc.subject.ods","destination":"DEST"}]}
            """;
        var serializer = new RuleSerializer();
        assertThrows(IllegalArgumentException.class, () -> serializer.deserializeTransformerFromJsonString(
                config.replace("FILE", "../edition.sqlite").replace("DEST", "dc.subject.ods")));
        assertThrows(IllegalArgumentException.class, () -> serializer.deserializeTransformerFromJsonString(
                config.replace("FILE", "edition.sqlite").replace("DEST", "dc.subject.*")));
    }

    private Path createEdition() throws Exception {
        Path file = Files.createDirectories(dir.resolve("PY/enrichments")).resolve("edition.sqlite");
        try (var db = DriverManager.getConnection("jdbc:sqlite:" + file);
             var statement = db.createStatement();
             var fixture = getClass().getResourceAsStream("/enrichment/edition.sql")) {
            for (String sql : new String(fixture.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split(";"))
                if (!sql.isBlank()) statement.execute(sql);
        }
        return file;
    }

    @Test void keepsMetricsWithEachOccurrenceAndFiltersBeforeWriting() throws Exception {
        Path file = createEdition();
        try (var db = DriverManager.getConnection("jdbc:sqlite:" + file);
             var sql = db.createStatement()) {
            sql.executeUpdate("""
                    INSERT INTO occurrences VALUES
                    (4,'dc.subject.ods','{"probability":0.4,"value":"ODS-03","flag":false,"empty":"","n":null,"list":[],"obj":{}}'),
                    (5,'dc.subject.ods','{"value":"ODS-10","probability":0.4}'),
                    (6,'dc.subject.ods','{"value":"ODS-10","probability":0.7}'),
                    (7,'dc.subject.ods','{"value":"ODS-12","probability":0.35}'),
                    (8,'dc.subject.ods','{"value":"ODS-13","probability":"0.8"}'),
                    (9,'dc.subject.ods','{"value":"ODS-14"}'),
                    (10,'dc.subject.ods','{"probability":0.8}')
                    """);
            sql.executeUpdate("INSERT INTO results VALUES(3,1,'ods',1,'2026-01-01',NULL)");
            sql.executeUpdate("INSERT INTO result_occurrences SELECT 3,id,id FROM occurrences WHERE id>=4");
        }
        var config = """
                {"@class":"org.lareferencia.core.worker.validation.transformer.ImportEnrichments",
                 "filename":"edition.sqlite","fields":[{"producer":"ods","source":"dc.subject.ods",
                 "destination":"dc.subject.prd_ods","condition":{"property":"probability","operator":"gte","threshold":0.4}}]}
                """;
        var rule = (ImportEnrichments) new RuleSerializer().deserializeTransformerFromJsonString(config);
        var record = new OAIRecord();
        record.setId("stored-id");
        var xml = new OAIRecordMetadata("id", "<metadata xmlns='http://www.lyncode.com/xoai'/>");
        try (var edition = new SQLiteEnrichmentEdition(file, "PY")) {
            rule.bind(edition);
            assertTrue(rule.transform(null, record, xml));
            var copy = new OAIRecordMetadata("id", xml.toString());
            assertFalse(rule.transform(null, record, copy));
            var groups = copy.getFieldMetadataOccurrences("dc.subject.prd_ods");
            assertEquals(3, groups.size());
            var pairs = groups.stream().map(group -> group.getDOMDocument().getDocumentElement())
                    .map(element -> element.getElementsByTagNameNS("*", "field"))
                    .map(nodes -> nodes.item(0).getTextContent() + "=" + nodes.item(1).getTextContent()).toList();
            assertEquals(List.of("ODS-03=0.4", "ODS-10=0.4", "ODS-10=0.7"), pairs);
            assertEquals(List.of("false"), copy.getFieldOcurrences("dc.subject.prd_ods:flag"));
            assertEquals(4, groups.get(0).getDOMDocument().getElementsByTagNameNS("*", "field").getLength());
        }
    }

    @Test void appliesPublishedFieldsByStoredIdentity() throws Exception {
        Path file = createEdition();
        var value = new ImportEnrichments.EnrichmentField();
        value.setProducer("rights");
        value.setSource("dc.rights.license_l2");
        var rule = new ImportEnrichments();
        rule.setFilename("edition.sqlite");
        rule.setFields(List.of(value));
        rule.validateConfiguration();
        var record = new OAIRecord();
        record.setId("stored-id");
        record.setIdentifier("rewritten-id");
        record.setOriginalMetadataHash("hash");
        var xml = new OAIRecordMetadata("id", "<metadata/>");
        xml.addFieldOcurrence(value.getSource(), "existing");
        try (var edition = new SQLiteEnrichmentEdition(file, "PY")) {
            rule.bind(edition);
            assertTrue(rule.transform(null, record, xml));
            assertEquals(List.of("existing","CC","BY"), xml.getFieldOcurrences(value.getSource()));
            assertEquals(List.of("BR", "BR"), xml.getFieldOcurrences(value.getSource() + ":jurisdiction"));
            assertFalse(rule.transform(null, record, xml));
            assertTrue(edition.read("missing").isEmpty());
        }
        var snapshot = new org.lareferencia.core.metadata.SnapshotMetadata();
        var network = new org.lareferencia.core.domain.Network();
        network.setAcronym("PY");
        snapshot.setNetwork(network);
        var previewXml = new OAIRecordMetadata("id", "<metadata/>");
        previewXml.addFieldOcurrence(value.getSource(), "existing");
        rule.preview(dir, snapshot, record, previewXml);
        // Both producers publish this field. Preview and runtime must both exclude the other producer's X.
        assertEquals(xml.toString(), previewXml.toString());
        assertThrows(Exception.class, () -> new SQLiteEnrichmentEdition(file, "BR"));
        try (var db = DriverManager.getConnection("jdbc:sqlite:" + file); var sql = db.createStatement()) {
            sql.executeUpdate("UPDATE package SET variant='processed'");
        }
        assertThrows(java.io.IOException.class, () -> new SQLiteEnrichmentEdition(file, "PY"));
        try (var absent = new SQLiteEnrichmentEdition(dir.resolve("missing"), "PY")) {
            assertEquals("absent", absent.digest());
        }
    }
}
