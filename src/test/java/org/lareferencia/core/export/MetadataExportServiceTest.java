package org.lareferencia.core.export;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.lareferencia.core.metadata.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MetadataExportServiceTest {
    @TempDir Path temp;
    Path mapping;
    ExportSourceResolver resolver;
    IMetadataStore store;
    MetadataExportService service;
    List<ExportSourceResolver.Source> sources;
    @BeforeEach void setup() throws Exception {
        mapping = temp.resolve("mapping.json");
        Files.writeString(mapping, XoaiExportMappingTest.spec("{\"titles\":{\"forEach\":\"dc.title.*\",\"fields\":{\"value\":{\"select\":\":value\",\"type\":\"string\",\"many\":false}}}}"));
        resolver = mock(ExportSourceResolver.class); store = mock(IMetadataStore.class);
        sources = List.of(source("RCAAP", 1), source("IBICT", 2));
        when(resolver.resolve(any())).thenReturn(new ExportSourceResolver.Selection(sources, ExportJson.JSON.createArrayNode()));
        when(store.getMetadata(any(), eq("original"))).thenReturn(XoaiExportMappingTest.XML);
        when(store.getMetadata(any(), eq("published"))).thenReturn(XoaiExportMappingTest.XML.replace("Outro", "Changed"));
        service = new MetadataExportService(resolver, store);
    }
    private ExportSourceResolver.Source source(String acronym, long id) throws Exception {
        Path directory = temp.resolve(acronym); Files.createDirectories(directory.resolve("catalog")); Files.createDirectories(directory.resolve("validation"));
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + directory.resolve("catalog/catalog.db")); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE oai_record(id TEXT PRIMARY KEY,identifier TEXT,datestamp TEXT,original_metadata_hash TEXT,deleted INTEGER)");
            s.execute("INSERT INTO oai_record VALUES ('abc','oai:same','2026-11-05','original',0),('def','oai:other','2026-11-05','original',0),('gone','oai:gone','2026-11-05',NULL,1)");
        }
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + directory.resolve("validation/validation.db")); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE record_validation(identifier_hash TEXT PRIMARY KEY,identifier TEXT,is_valid INTEGER,is_transformed INTEGER,published_metadata_hash TEXT)");
            s.execute("INSERT INTO record_validation VALUES ('abc','oai:same',1,1,'published'),('def','oai:other',0,0,'original')");
        }
        SnapshotMetadata metadata = new SnapshotMetadata(id); var network = new org.lareferencia.core.domain.Network(); network.setAcronym(acronym); metadata.setNetwork(network);
        return new ExportSourceResolver.Source("source-" + id, metadata, directory, ExportJson.object().put("network", acronym), () -> {});
    }
    private ExportRequest request(String variant, String format, String layout, boolean validOnly, String compression, Long maxRecords, Long maxBytes) {
        return new ExportRequest(List.of("RCAAP", "IBICT"), false, variant, format, format.equals("xml") ? null : mapping,
                layout, "none", maxRecords, maxBytes, compression, validOnly, temp.resolve("output"));
    }
    @Test void twoSourcesBothVariantsBatchAndRemapWithoutMutatingDatabases() throws Exception {
        Map<Path,String> before = new HashMap<>();
        for (var source : sources) for (String file : List.of("catalog/catalog.db", "validation/validation.db"))
            before.put(source.directory().resolve(file), ExportJson.hash(source.directory().resolve(file)));
        for (String variant : List.of("original", "processed")) {
            var result = service.export(request(variant, "jsonl", "collection", false, "gzip", 1L, null));
            assertEquals("COMPLETE", result.status()); assertEquals(4, result.exported());
            JsonNode manifest = ExportJson.JSON.readTree(result.directory().resolve("manifest.json").toFile());
            assertEquals(4, manifest.path("counts").path("attempted").asInt());
            try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + result.directory().resolve("records.sqlite"));
                    Statement s = c.createStatement(); ResultSet rs = s.executeQuery("SELECT * FROM records ORDER BY record_key")) {
                int count = 0;
                while (rs.next()) {
                    Path file = result.directory().resolve(rs.getString("file"));
                    String text;
                    try (var input = new GZIPInputStream(Files.newInputStream(file))) { text = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8); }
                    JsonNode record = ExportJson.JSON.readTree(text);
                    assertEquals(rs.getString("network"), record.path("network").asText());
                    assertEquals(rs.getString("catalog_id"), record.path("catalogId").asText());
                    assertFalse(record.has("recordKey")); assertFalse(record.has("source")); assertFalse(record.has("input"));
                    assertFalse(record.has("exportId")); assertFalse(record.toString().contains("payloadHash"));
                    assertEquals(rs.getString("metadata_hash"), record.path("metadataHash").asText());
                    assertEquals(rs.getString("identifier"), record.path("identifier").asText());
                    assertEquals(1, rs.getInt("position"));
                    String expected = variant.equals("processed") && rs.getString("catalog_id").equals("abc") ? "Changed" : "Outro";
                    assertEquals(expected, record.at("/data/titles/1/value").asText());
                    var source = sources.stream().filter(x -> x.acronym().equals(rsString(record, "network"))).findFirst().orElseThrow();
                    try (Connection original = DriverManager.getConnection("jdbc:sqlite:" + source.directory().resolve("catalog/catalog.db"));
                            PreparedStatement lookup = original.prepareStatement("SELECT identifier FROM oai_record WHERE id=?")) {
                        lookup.setString(1, record.path("catalogId").asText());
                        try (ResultSet match = lookup.executeQuery()) { assertTrue(match.next()); assertEquals(record.path("identifier").asText(), match.getString(1)); }
                    }
                    count++;
                }
                assertEquals(4, count);
            }
            for (JsonNode file : manifest.path("files")) assertEquals(file.path("sha256").asText(), ExportJson.hash(result.directory().resolve(file.path("path").asText())));
            assertFalse(Files.exists(result.directory().resolve("records.sqlite-wal")));
        }
        for (var item : before.entrySet()) assertEquals(item.getValue(), ExportJson.hash(item.getKey()));
    }
    private static String rsString(JsonNode record, String field) { return record.path(field).asText(); }
    @Test void jsonArraysAndXmlLayoutsRemainWellFormedAndIndividuallyLocated() throws Exception {
        for (String format : List.of("json", "xml")) for (String layout : format.equals("xml") ? List.of("collection", "per-record") : List.of("collection")) {
            var result = service.export(request("original", format, layout, false, "none", null, null));
            assertEquals(4, result.exported(), () -> { try { return Files.readString(result.directory().resolve("errors.jsonl")); } catch (Exception e) { return e.toString(); } });
            var manifest = ExportJson.JSON.readTree(result.directory().resolve("manifest.json").toFile());
            for (var file : manifest.path("files")) {
                String path = file.path("path").asText();
                if (!path.startsWith("data/") || !path.endsWith("." + format)) continue;
                String text = Files.readString(result.directory().resolve(path));
                if (format.equals("json")) assertEquals(4, ExportJson.JSON.readTree(text).size());
                else {
                    var document = ExportXml.parse(text);
                    if (layout.equals("collection")) assertEquals(4, document.getElementsByTagName("record").getLength());
                    else assertEquals("metadata", document.getDocumentElement().getLocalName());
                }
            }
        }
    }
    @Test void missingXmlProducesPartialWithErrorsAndFilteredRowsAreIndexed() throws Exception {
        when(store.getMetadata(any(), eq("published"))).thenThrow(new MetadataRecordStoreException("missing"));
        var result = service.export(request("processed", "jsonl", "collection", true, "none", null, null));
        assertEquals("PARTIAL", result.status()); assertEquals(2, result.errors()); assertEquals(2, result.filtered());
        assertEquals(2, Files.readAllLines(result.directory().resolve("errors.jsonl")).size());
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + result.directory().resolve("records.sqlite")); Statement s = c.createStatement();
                ResultSet rows = s.executeQuery("SELECT count(*) FROM records")) { assertTrue(rows.next()); assertEquals(4, rows.getInt(1)); }
    }
    @Test void missingValidationIsFailureAndChangedSourceIsDetected() throws Exception {
        var original = sources.get(0);
        AtomicInteger calls = new AtomicInteger();
        var unstable = new ExportSourceResolver.Source(original.reference(), original.metadata(), original.directory(), original.provenance(), () -> {
            if (calls.incrementAndGet() > 1) throw new IllegalStateException("changed");
        });
        when(resolver.resolve(any())).thenReturn(new ExportSourceResolver.Selection(List.of(unstable), ExportJson.JSON.createArrayNode()));
        var failed = assertThrows(MetadataExportService.ExportFailure.class, () -> service.export(request("processed", "jsonl", "collection", false, "none", null, null)));
        assertEquals("FAILED", ExportJson.JSON.readTree(failed.directory().resolve("manifest.json").toFile()).path("status").asText());
        when(resolver.resolve(any())).thenReturn(new ExportSourceResolver.Selection(List.of(original), ExportJson.JSON.createArrayNode()));
        Files.delete(original.directory().resolve("validation/validation.db"));
        assertThrows(MetadataExportService.ExportFailure.class, () -> service.export(request("processed", "jsonl", "collection", false, "none", null, null)));
    }
    @Test void recordFilterUsesSelectedVariantAndPreservesAllOccurrences() throws Exception {
        var spec = (com.fasterxml.jackson.databind.node.ObjectNode) ExportJson.JSON.readTree(mapping.toFile());
        var filter = spec.putObject("recordFilter");
        filter.putArray("select").add("dc.title").add("dc.title.*");
        filter.putArray("startsWithAny").add("unused").add("Chang");
        Files.writeString(mapping, spec.toString());
        var request = request("processed", "jsonl", "collection", false, "none", null, null);
        var result = service.export(request);
        assertEquals(2, result.exported());
        assertEquals(2, result.filtered());
        assertEquals(0, result.errors());
        var manifest = ExportJson.JSON.readTree(result.directory().resolve("manifest.json").toFile());
        assertEquals(2, manifest.at("/filteredBy/recordFilter").intValue());
        var preview = service.preview(request, 4);
        var lines = Files.readAllLines(result.directory().resolve("data/part-000001.jsonl"));
        for (int i = 0; i < 2; i++) {
            var record = ExportJson.JSON.readTree(lines.get(i));
            assertEquals(preview.path("records").get(i), record);
            assertEquals(2, record.at("/data/titles").size());
        }
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + result.directory().resolve("records.sqlite"));
             Statement s = c.createStatement();
             ResultSet rows = s.executeQuery("SELECT count(*) FROM records WHERE status='FILTERED' AND file IS NULL")) {
            assertTrue(rows.next());
            assertEquals(2, rows.getInt(1));
        }
        filter.putArray("startsWithAny").add(" ");
        Files.writeString(mapping, spec.toString());
        assertThrows(IllegalArgumentException.class, () -> service.validateMapping(mapping));
    }

    @Test void previewDoesNotWriteAndLimitsAttemptedRecords() throws Exception {
        var preview = service.preview(request("processed", "jsonl", "collection", false, "none", null, null), 1);
        assertEquals(1, preview.path("records").size()); assertFalse(Files.exists(temp.resolve("output")));
    }
    @Test void rejectsDuplicateKeysAndTrailingMappingContent() throws Exception {
        Files.writeString(mapping, Files.readString(mapping) + " {}");
        assertThrows(Exception.class, () -> service.validateMapping(mapping));
        Files.writeString(mapping, "{\"name\":\"a\",\"name\":\"b\"}");
        assertThrows(Exception.class, () -> service.validateMapping(mapping));
    }
    private void changeValidation(String sql) throws Exception {
        for (var source : sources) try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + source.directory().resolve("validation/validation.db")); Statement statement = c.createStatement()) {
            statement.execute(sql);
        }
    }
    @Test void missingValidationRowsAndIdentityConflictsAreRecordErrorsWithoutFallback() throws Exception {
        changeValidation("UPDATE record_validation SET identifier='oai:wrong' WHERE identifier_hash='abc'");
        changeValidation("DELETE FROM record_validation WHERE identifier_hash='def'");
        var result = service.export(request("processed", "jsonl", "collection", false, "none", null, null));
        assertEquals("PARTIAL", result.status()); assertEquals(4, result.errors()); assertEquals(0, result.exported());
        verifyNoInteractions(store);
        String errors = Files.readString(result.directory().resolve("errors.jsonl"));
        assertTrue(errors.contains("does not match")); assertTrue(errors.contains("Validation record missing"));
    }
    @Test void missingPublishedHashesAndMalformedXmlAreReported() throws Exception {
        changeValidation("UPDATE record_validation SET published_metadata_hash=NULL WHERE identifier_hash='abc'");
        when(store.getMetadata(any(), eq("original"))).thenReturn("<broken>");
        var result = service.export(request("processed", "jsonl", "collection", false, "none", null, null));
        assertEquals(4, result.errors());
        String errors = Files.readString(result.directory().resolve("errors.jsonl"));
        assertTrue(errors.contains("Selected metadata hash missing")); assertTrue(errors.contains("SAXParseException"));
    }
    @Test void originalExportWorksWithoutValidationAndEmptySourcesAreComplete() throws Exception {
        for (var source : sources) Files.delete(source.directory().resolve("validation/validation.db"));
        assertEquals(4, service.export(request("original", "jsonl", "collection", false, "none", null, null)).exported());
        for (var source : sources) try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + source.directory().resolve("catalog/catalog.db")); Statement statement = c.createStatement()) {
            statement.execute("DELETE FROM oai_record");
        }
        var empty = service.export(request("original", "jsonl", "collection", false, "none", null, null));
        assertEquals("COMPLETE", empty.status()); assertEquals(0, empty.attempted());
    }
    @Test void interruptionPreservesAFailedManifestAndStandaloneIndex() throws Exception {
        when(store.getMetadata(any(), eq("published"))).thenAnswer(call -> {
            Thread.currentThread().interrupt(); return XoaiExportMappingTest.XML;
        });
        try {
            var failure = assertThrows(MetadataExportService.ExportFailure.class,
                    () -> service.export(request("processed", "jsonl", "collection", false, "none", null, null)));
            assertTrue(Thread.currentThread().isInterrupted());
            Thread.interrupted();
            assertEquals("FAILED", ExportJson.JSON.readTree(failure.directory().resolve("manifest.json").toFile()).path("status").asText());
            assertTrue(Files.isRegularFile(failure.directory().resolve("records.sqlite")));
        } finally { Thread.interrupted(); }
    }
    @Test void nonEmptyWalsRefuseImmutableReadsAndFailThePackage() throws Exception {
        var source = sources.get(0);
        // A WAL-mode catalog left with an open connection simulates an unfinalized snapshot.
        Connection pending = DriverManager.getConnection("jdbc:sqlite:" + source.directory().resolve("catalog/catalog.db"));
        try (Statement s = pending.createStatement()) {
            s.execute("PRAGMA journal_mode=WAL");
            s.execute("INSERT INTO oai_record VALUES ('new','oai:new','2026-11-05','original',0)");
        }
        assertTrue(Files.size(source.directory().resolve("catalog/catalog.db-wal")) > 0);
        var failure = assertThrows(MetadataExportService.ExportFailure.class,
                () -> service.export(request("original", "jsonl", "collection", false, "none", null, null)));
        assertTrue(failure.getMessage().contains("non-empty WAL"), failure.getMessage());
        assertEquals("FAILED", ExportJson.JSON.readTree(failure.directory().resolve("manifest.json").toFile()).path("status").asText());
        // Empty sidecar WALs are harmless once the database is checkpointed.
        pending.close();
        for (var each : sources) try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + each.directory().resolve("catalog/catalog.db")); Statement s = c.createStatement()) {
            if (each == source) s.execute("DELETE FROM oai_record WHERE id='new'");
            s.execute("PRAGMA journal_mode=DELETE");
        }
        assertEquals(4, service.export(request("original", "jsonl", "collection", false, "none", null, null)).exported());
    }
    @Test void networkPartitionsAreSeparatedAndIndexPositionsRecoverJsonAndXml() throws Exception {
        for (String format : List.of("json", "xml")) {
            var request = new ExportRequest(List.of("RCAAP", "IBICT"), false, "original", format,
                    format.equals("xml") ? null : mapping, "collection", "network", 2L, null, "gzip", false, temp.resolve("output"));
            var result = service.export(request);
            try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + result.directory().resolve("records.sqlite"));
                    Statement statement = c.createStatement(); ResultSet rows = statement.executeQuery("SELECT * FROM records ORDER BY record_key")) {
                while (rows.next()) {
                    String path = rows.getString("file"); assertTrue(path.startsWith(rows.getString("network") + "/"));
                    String text;
                    try (var input = new GZIPInputStream(Files.newInputStream(result.directory().resolve(path)))) {
                        text = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
                    }
                    int position = rows.getInt("position");
                    String key = format.equals("json") ? ExportJson.JSON.readTree(text).get(position).path("network").asText() + "_" + ExportJson.JSON.readTree(text).get(position).path("catalogId").asText()
                            : ((org.w3c.dom.Element) ExportXml.parse(text).getElementsByTagName("record").item(position)).getAttribute("recordKey");
                    assertEquals(rows.getString("record_key"), key);
                }
            }
        }
    }

    private void changeCatalog(String sql) throws Exception {
        Path path = sources.get(0).directory().resolve("catalog/catalog.db");
        try (Connection db = DriverManager.getConnection("jdbc:sqlite:" + path); Statement stmt = db.createStatement()) {
            stmt.execute(sql);
        }
    }

    private static long count(Path dir, String query) throws SQLException {
        try (Connection db = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("inventory.sqlite").toUri() + "?mode=ro&immutable=1");
                Statement stmt = db.createStatement(); ResultSet result = stmt.executeQuery(query)) {
            assertTrue(result.next());
            return result.getLong(1);
        }
    }

    @Test void incrementalExportChainsUsingOnlyTheLastPackageAndReadsOnlyChangedXml() throws Exception {
        var request = request("original", "jsonl", "collection", false, "gzip", null, null);
        Path full = service.export(request).directory();
        assertFalse(Files.exists(full.resolve("inventory.sqlite")));
        String indexHash = ExportJson.hash(full.resolve("records.sqlite"));
        changeCatalog("UPDATE oai_record SET original_metadata_hash='published' WHERE id='abc'");
        changeCatalog("UPDATE oai_record SET deleted=1 WHERE id='def'");
        changeCatalog("UPDATE oai_record SET deleted=0,original_metadata_hash='original' WHERE id='gone'");
        clearInvocations(store);
        var delta = service.export(request, full);
        assertEquals(2, delta.attempted());
        assertEquals(2, delta.exported());
        verify(store, times(2)).getMetadata(any(), anyString());
        assertEquals(indexHash, ExportJson.hash(full.resolve("records.sqlite")));
        var manifest = ExportJson.JSON.readTree(delta.directory().resolve("manifest.json").toFile());
        var info = manifest.path("incremental");
        assertEquals(1, info.path("added").intValue());
        assertEquals(1, info.path("updated").intValue());
        assertEquals(1, info.path("removed").intValue());
        assertEquals(2, info.path("unchanged").intValue());
        assertEquals(4, info.path("current").intValue());
        assertEquals(1, count(delta.directory(), "SELECT count(*) FROM removed WHERE catalog_id='def' AND network='RCAAP' AND reason='ABSENT'"));
        assertEquals(1, count(delta.directory(), "SELECT count(*) FROM inventory WHERE catalog_id='def' AND network='IBICT' AND action='KEEP'"));
        for (var entry : manifest.path("files"))
            assertEquals(entry.path("sha256").asText(), ExportJson.hash(delta.directory().resolve(entry.path("path").asText())));
        Files.move(full, temp.resolve("archived"));
        changeCatalog("UPDATE oai_record SET datestamp='later'");
        clearInvocations(store);
        var repeat = service.export(request, delta.directory());
        assertEquals("COMPLETE", repeat.status());
        assertEquals(0, repeat.attempted());
        assertEquals(4, count(repeat.directory(), "SELECT count(*) FROM inventory WHERE action='KEEP'"));
        assertEquals(0, count(repeat.directory(), "SELECT count(*) FROM removed"));
        verifyNoInteractions(store);
        changeCatalog("DELETE FROM oai_record");
        var empty = service.export(request, repeat.directory());
        assertEquals(0, empty.attempted());
        assertEquals(2, count(empty.directory(), "SELECT count(*) FROM removed WHERE network='RCAAP'"));
        assertEquals(2, count(empty.directory(), "SELECT count(*) FROM inventory"));
    }

    @Test void validityChangesAffectMembershipEvenWithTheSameHash() throws Exception {
        var request = request("original", "jsonl", "collection", true, "none", null, null);
        Path full = service.export(request).directory();
        changeValidation("UPDATE record_validation SET is_valid=1-is_valid");
        var delta = service.export(request, full);
        assertEquals(2, delta.exported());
        assertEquals(2, delta.filtered());
        assertEquals(2, count(delta.directory(), "SELECT count(*) FROM removed WHERE reason='FILTERED' AND catalog_id='abc'"));
        assertEquals(2, count(delta.directory(), "SELECT count(*) FROM inventory WHERE action='ADD' AND catalog_id='def'"));
        assertEquals(0, service.export(request, delta.directory()).attempted());
    }

    @Test void removalOnlyDeltaSkipsXmlAndPreservesCurrentValidityWithoutValidOnly() throws Exception {
        var request = request("original", "jsonl", "collection", false, "gzip", null, null);
        Path full = service.export(request).directory();
        changeCatalog("DELETE FROM oai_record WHERE id='abc'");
        changeValidation("UPDATE record_validation SET is_valid=1");
        clearInvocations(store);
        var result = service.export(request, full);
        assertTrue(result.successful());
        assertEquals(0, result.exported());
        assertEquals(1, count(result.directory(), "SELECT count(*) FROM removed WHERE catalog_id='abc'"));
        assertEquals(3, count(result.directory(), "SELECT count(*) FROM inventory WHERE is_valid=1 AND action='KEEP'"));
        verifyNoInteractions(store);
    }

    @Test void checksumAndPopulationAreBothRequiredToTrustTheBase() throws Exception {
        var request = request("original", "jsonl", "collection", false, "none", null, null);
        Path full = service.export(request).directory();
        Path delta = service.export(request, full).directory();
        Path manifest = delta.resolve("manifest.json");
        var json = (com.fasterxml.jackson.databind.node.ObjectNode) ExportJson.JSON.readTree(manifest.toFile());
        ((com.fasterxml.jackson.databind.node.ObjectNode) json.get("incremental")).put("active", 5);
        ExportJson.write(manifest, json);
        assertThrows(MetadataExportService.ExportFailure.class, () -> service.export(request, delta));
        Path inventory = delta.resolve("inventory.sqlite");
        byte[] bytes = Files.readAllBytes(inventory);
        bytes[bytes.length - 1] ^= 1;
        Files.write(inventory, bytes);
        var error = assertThrows(IllegalArgumentException.class, () -> service.export(request, delta));
        assertTrue(error.getMessage().contains("inventory.sqlite"));
    }

    @Test void processedDeltaReevaluatesTheProfileFilterOnlyWhenPublishedHashChanges() throws Exception {
        var spec = (com.fasterxml.jackson.databind.node.ObjectNode) ExportJson.JSON.readTree(mapping.toFile());
        var filter = spec.putObject("recordFilter");
        filter.putArray("select").add("dc.title.*");
        filter.putArray("startsWithAny").add("Chang");
        Files.writeString(mapping, spec.toString());
        var request = request("processed", "jsonl", "collection", false, "none", null, null);
        Path full = service.export(request).directory();
        changeCatalog("UPDATE oai_record SET original_metadata_hash='other'");
        clearInvocations(store);
        assertEquals(0, service.export(request, full).attempted());
        verifyNoInteractions(store);
        changeValidation("UPDATE record_validation SET published_metadata_hash=CASE identifier_hash WHEN 'abc' THEN 'original' ELSE 'published' END");
        var delta = service.export(request, full);
        assertEquals(2, delta.exported());
        assertEquals(2, count(delta.directory(), "SELECT count(*) FROM removed WHERE catalog_id='abc'"));
        assertEquals(2, count(delta.directory(), "SELECT count(*) FROM inventory WHERE action='ADD' AND catalog_id='def'"));
    }

    @Test void errorsNeverBecomeRemovalsOrUsableBaselines() throws Exception {
        var request = request("processed", "xml", "per-record", false, "gzip", null, null);
        Path full = service.export(request).directory();
        assertEquals(0, service.export(request, full).attempted());
        changeValidation("DELETE FROM record_validation WHERE identifier_hash='abc'");
        var delta = service.export(request, full);
        assertEquals("PARTIAL", delta.status());
        assertEquals(2, delta.errors());
        assertEquals(0, count(delta.directory(), "SELECT count(*) FROM removed"));
        assertThrows(IllegalArgumentException.class, () -> service.export(request, delta.directory()));
    }

    @Test void rejectsMismatchedSelectionProfileOrDamagedInventoryBeforeExporting() throws Exception {
        var request = request("original", "jsonl", "collection", false, "none", null, null);
        Path full = service.export(request).directory();
        Path delta = service.export(request, full).directory();
        clearInvocations(store);
        Files.delete(delta.resolve("inventory.sqlite"));
        assertThrows(IllegalArgumentException.class, () -> service.export(request, delta));
        assertThrows(IllegalArgumentException.class, () -> service.export(
                request("processed", "jsonl", "collection", false, "none", null, null), full));
        assertThrows(IllegalArgumentException.class, () -> service.export(
                request("original", "jsonl", "collection", true, "none", null, null), full));
        String profile = Files.readString(mapping);
        Files.writeString(mapping, profile.replace("titles", "names"));
        assertThrows(IllegalArgumentException.class, () -> service.export(request, full));
        Files.writeString(mapping, profile);
        when(resolver.resolve(any())).thenReturn(new ExportSourceResolver.Selection(List.of(sources.get(0)), ExportJson.JSON.createArrayNode()));
        assertThrows(IllegalArgumentException.class, () -> service.export(request, full));
        when(resolver.resolve(any())).thenReturn(new ExportSourceResolver.Selection(sources, ExportJson.JSON.createArrayNode()));
        Files.writeString(full.resolve("records.sqlite"), "corrupt", StandardOpenOption.APPEND);
        assertThrows(IllegalArgumentException.class, () -> service.export(request, full));
        verifyNoInteractions(store);
    }

    @Test void changedOaiIdentityFailsThePackage() throws Exception {
        var request = request("original", "jsonl", "collection", false, "none", null, null);
        Path full = service.export(request).directory();
        changeCatalog("UPDATE oai_record SET identifier='oai:another' WHERE id='abc'");
        var failure = assertThrows(MetadataExportService.ExportFailure.class, () -> service.export(request, full));
        assertTrue(failure.getMessage().contains("OAI identifier changed"));
        assertFalse(Files.exists(failure.directory().resolve("inventory.sqlite")));
    }
}
