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

    @Test void appliesPublishedFieldsByStoredIdentity() throws Exception {
        Path file = Files.createDirectories(dir.resolve("PY/enrichments")).resolve("edition.sqlite");
        try (var db = DriverManager.getConnection("jdbc:sqlite:" + file);
             var statement = db.createStatement();
             var fixture = getClass().getResourceAsStream("/enrichment/edition.sql")) {
            for (String sql : new String(fixture.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split(";"))
                if (!sql.isBlank()) statement.execute(sql);
        }
        var value = new ImportEnrichments.EnrichmentField();
        value.setProducer("rights");
        value.setSource("dc.rights.license_l2");
        var country = new ImportEnrichments.EnrichmentField();
        country.setSource(value.getSource());
        country.setProperty("jurisdiction");
        country.setProducer("rights");
        country.setDestination("dc.rights.country");
        var rule = new ImportEnrichments();
        rule.setFilename("edition.sqlite");
        rule.setFields(List.of(value, country));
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
            assertEquals(List.of("BR"), xml.getFieldOcurrences(country.getDestination()));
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
