package org.lareferencia.core.export;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import org.lareferencia.core.metadata.IMetadataStore;
import org.lareferencia.core.util.PathUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/** Streaming export orchestration; no mutation of snapshots or metadata. */
@Service
public class MetadataExportService {
    private static final Logger log = LoggerFactory.getLogger(MetadataExportService.class);
    /** Cumulative progress is logged every N attempted records, matching other long-running shell loops. */
    private static final long PROGRESS_INTERVAL = 10000;
    public record Result(Path directory, String status, long attempted, long exported, long filtered, long errors) {
        public boolean successful() { return status.equals("COMPLETE"); }
    }
    public static final class ExportFailure extends Exception {
        private final Path directory;
        ExportFailure(Path directory, Exception cause) { super("Export failed at " + directory + ": " + cause.getMessage(), cause); this.directory = directory; }
        public Path directory() { return directory; }
    }
    private final ExportSourceResolver resolver;
    private final IMetadataStore metadata;
    public MetadataExportService(ExportSourceResolver resolver, IMetadataStore metadata) { this.resolver = resolver; this.metadata = metadata; }
    public XoaiExportMapping validateMapping(Path path) throws Exception {
        JsonNode specification;
        try (InputStream input = Files.newInputStream(path)) {
            var reader = ExportJson.JSON.reader().with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
            specification = reader.readTree(input);
        }
        if (specification == null) throw new IllegalArgumentException("Empty mapping");
        return new XoaiExportMapping(specification);
    }
    @org.springframework.transaction.annotation.Transactional(propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    public Result export(ExportRequest request) throws Exception {
        return export(request, null);
    }

    /** Compare against an immutable export without changing the full-export request contract. */
    @org.springframework.transaction.annotation.Transactional(propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    public Result export(ExportRequest request, Path sinceExport) throws Exception {
        if (request.output() == null) throw new IllegalArgumentException("output is required");
        XoaiExportMapping mapping = request.mapping() == null ? null : validateMapping(request.mapping());
        var selection = resolver.resolve(request);
        String exportId = "exp-" + UUID.randomUUID();
        Path root = request.output().toAbsolutePath().normalize().resolve(exportId);
        ObjectNode manifest = manifest(exportId, request, selection);
        if (mapping != null) manifest.put("mappingHash", XoaiExportMapping.canonicalHash(mapping.specification()));
        ExportBaseline base = sinceExport == null ? null : ExportBaseline.read(sinceExport, manifest);
        Files.createDirectories(root.getParent()); Files.createDirectory(root);
        Path inventoryFile = root.resolve("inventory.sqlite.tmp");
        long attempted = 0, exported = 0, filtered = 0, errors = 0, filteredByMapping = 0;
        Exception failure = null;
        ExportBatchWriter batches = new ExportBatchWriter(root, request);
        Path errorFile = root.resolve("errors.jsonl.tmp"), indexFile = root.resolve("records.sqlite.tmp");
        try {
            ExportJson.write(root.resolve("manifest.json"), manifest);
            if (mapping != null) {
                ExportJson.write(root.resolve("mapping.json"), mapping.specification());
            }
            try (ExportInventory inventory = base == null ? null : new ExportInventory(inventoryFile, base);
                    ExportRecordIndex index = new ExportRecordIndex(indexFile);
                    BufferedWriter errorWriter = Files.newBufferedWriter(errorFile, StandardCharsets.UTF_8);
                    ExportBatchWriter writer = batches) {
                for (var source : selection.sources()) {
                    source.verification().verify();
                    long sourceAttempted = 0, sourceExported = 0, sourceFiltered = 0, sourceErrors = 0;
                    log.info("Export {}: source {} ({}): started", exportId, source.reference(), source.acronym());
                    try (ExportCatalogReader catalog = new ExportCatalogReader(source, needsValidation(request))) {
                        if (inventory != null) inventory.beginSource(source.acronym());
                        ExportCatalogReader.Row row;
                        while ((row = catalog.next()) != null) {
                            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Export interrupted");
                            var previous = inventory == null ? null : inventory.match(row);
                            String hash = selectedHash(row, request.variant());
                            ObjectNode envelope = null;
                            Prepared prepared = null;
                            String status = "FILTERED", errorMessage = null;
                            try {
                                validateRow(row, request);
                                if (inventory != null && inventory.reuse(previous, row, hash, request.validOnly())) continue;
                                envelope = envelope(exportId, source, row, request.variant());
                                if (!request.validOnly() || Boolean.TRUE.equals(row.valid())) {
                                    prepared = prepare(envelope, source, request, mapping);
                                    if (prepared == null) filteredByMapping++;
                                }
                            } catch (RecordFailure e) {
                                if (envelope == null) envelope = envelope(exportId, source, row, request.variant());
                                status = "ERROR";
                                errorMessage = e.getMessage();
                                ObjectNode error = compact(envelope); error.remove("data");
                                error.put("error", errorMessage);
                                errorWriter.write(ExportJson.JSON.writeValueAsString(error)); errorWriter.newLine();
                            }
                            ExportBatchWriter.Location location = null;
                            if (prepared != null) {
                                String partition = request.partitionBy().equals("none") ? "data" : PathUtils.sanitizeNetworkAcronym(source.acronym());
                                location = writer.write(partition, PathUtils.sanitizeNetworkAcronym(source.acronym()) + "_" + row.id(), prepared.bytes());
                                status = "EXPORTED";
                                exported++; sourceExported++;
                            } else if (status.equals("FILTERED")) {
                                filtered++; sourceFiltered++;
                            } else {
                                errors++; sourceErrors++;
                            }
                            index.add(envelope, row, status, location, errorMessage);
                            if (inventory != null) inventory.record(previous, row, hash, status);
                            attempted++; sourceAttempted++;
                            if (attempted % PROGRESS_INTERVAL == 0)
                                log.info("Export {}: attempted {}, exported {}, filtered {}, errors {}",
                                        exportId, attempted, exported, filtered, errors);
                        }
                        if (inventory != null) inventory.endSource();
                    }
                    log.info("Export {}: source {} ({}): finished: attempted {}, exported {}, filtered {}, errors {}",
                            exportId, source.reference(), source.acronym(), sourceAttempted, sourceExported, sourceFiltered, sourceErrors);
                    source.verification().verify();
                }
                if (inventory != null) inventory.finish((ObjectNode) manifest.get("incremental"), exported, errors);
            }
            for (var source : selection.sources()) source.verification().verify();
            if (base != null) ExportJson.move(inventoryFile, root.resolve("inventory.sqlite"));
        } catch (Exception e) { failure = e; }
        // Preserve the index and diagnostics even when a package is failed.
        try {
            if (Files.exists(indexFile)) ExportJson.move(indexFile, root.resolve("records.sqlite"));
            if (Files.exists(errorFile)) ExportJson.move(errorFile, root.resolve("errors.jsonl"));
            String status = failure != null ? "FAILED" : errors > 0 ? "PARTIAL" : "COMPLETE";
            manifest.put("status", status).put("finishedAt", Instant.now().toString());
            manifest.putObject("counts").put("attempted", attempted).put("exported", exported).put("filtered", filtered).put("errors", errors);
            manifest.putObject("filteredBy").put("recordFilter", filteredByMapping).put("validOnly", filtered - filteredByMapping);
            manifest.putObject("warnings").put("oversizedRecords", batches.oversizedRecords);
            if (failure != null) manifest.put("failure", failure.toString());
            ExportJson.writeManifest(root, manifest);
            if (base != null && status.equals("COMPLETE")) {
                var changes = manifest.path("incremental");
                log.info("Export {}: added {}, updated {}, removed {}, unchanged {}, current {}",
                        exportId, changes.get("added"), changes.get("updated"), changes.get("removed"),
                        changes.get("unchanged"), changes.get("current"));
            }
        } catch (Exception e) {
            if (failure == null) failure = e; else failure.addSuppressed(e);
            manifest.put("status", "FAILED").put("failure", failure.toString());
            try { ExportJson.write(root.resolve("manifest.json"), manifest); }
            catch (Exception suppressed) { failure.addSuppressed(suppressed); }
        }
        if (failure != null) { if (failure instanceof InterruptedException) Thread.currentThread().interrupt(); throw new ExportFailure(root, failure); }
        return new Result(root, errors > 0 ? "PARTIAL" : "COMPLETE", attempted, exported, filtered, errors);
    }
    /** Preview uses the same identity/projection contract but creates no files. Limit counts attempted rows. */
    @org.springframework.transaction.annotation.Transactional(propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    public ObjectNode preview(ExportRequest request, int limit) throws Exception {
        if (limit < 1) throw new IllegalArgumentException("limit must be positive");
        XoaiExportMapping mapping = validateMapping(request.mapping());
        var selection = resolver.resolve(request);
        ObjectNode preview = ExportJson.object(); ArrayNode records = preview.putArray("records"), errors = preview.putArray("errors");
        preview.set("skippedSources", selection.skipped());
        int attempted = 0;
        for (var source : selection.sources()) {
            source.verification().verify();
            try (ExportCatalogReader catalog = new ExportCatalogReader(source, needsValidation(request))) {
                ExportCatalogReader.Row row;
                while (attempted < limit && (row = catalog.next()) != null) {
                    attempted++;
                    ObjectNode envelope = envelope("preview", source, row, request.variant());
                    try {
                        validateRow(row, request);
                        if (request.validOnly() && !Boolean.TRUE.equals(row.valid())) continue;
                        if (prepare(envelope, source, request, mapping) != null) records.add(compact(envelope));
                    } catch (RecordFailure e) { errors.add(compact(envelope).put("error", e.getMessage())); }
                }
            }
            source.verification().verify();
            if (attempted >= limit) break;
        }
        preview.put("attempted", attempted); return preview;
    }
    private static boolean needsValidation(ExportRequest request) { return request.variant().equals("processed") || request.validOnly(); }
    private static void validateRow(ExportCatalogReader.Row row, ExportRequest request) throws RecordFailure {
        if (row.id() == null || !row.id().matches("[A-Za-z0-9_-]+") || row.identifier() == null)
            throw new RecordFailure("Missing or unsafe catalog identity");
        if (row.originalHash() == null || row.originalHash().isBlank()) throw new RecordFailure("Original metadata hash missing");
        if (row.validationIdentifier() != null && !row.identifier().equals(row.validationIdentifier())) throw new RecordFailure("Validation identifier does not match catalog");
        if (needsValidation(request) && (row.valid() == null || row.validationIdentifier() == null)) throw new RecordFailure("Validation record missing");
        if (Boolean.TRUE.equals(row.validationDeleted())) throw new RecordFailure("Active catalog record has deleted validation result");
    }
    private record Prepared(byte[] bytes) {}
    private Prepared prepare(ObjectNode envelope, ExportSourceResolver.Source source, ExportRequest request, XoaiExportMapping mapping) throws RecordFailure {
        try {
            String hash = envelope.path("input").path("metadataHash").asText(null);
            if (hash == null || hash.isBlank()) throw new IllegalArgumentException("Selected metadata hash missing");
            String xml = metadata.getMetadata(source.metadata(), hash);
            if (xml == null) throw new IllegalArgumentException("Metadata store returned null");
            if (mapping != null) {
                var data = mapping.projectIfSelected(ExportXml.parse(xml));
                if (data.isEmpty()) return null;
                envelope.set("data", data.get());
                return new Prepared(ExportJson.JSON.writeValueAsBytes(compact(envelope)));
            }
            var document = ExportXml.parse(xml);
            if (request.layout().equals("per-record")) return new Prepared(xml.getBytes(StandardCharsets.UTF_8));
            StringBuilder record = new StringBuilder("<record");
            record.append(" exportId=\"").append(ExportXml.attribute(envelope.path("exportId").asText())).append("\" recordKey=\"")
                    .append(ExportXml.attribute(envelope.path("recordKey").asText())).append("\">");
            for (String group : List.of("source", "input")) {
                record.append('<').append(group);
                var fields = envelope.path(group).fields();
                while (fields.hasNext()) { var item = fields.next(); if (!item.getValue().isNull()) record.append(' ').append(item.getKey()).append("=\"").append(ExportXml.attribute(item.getValue().asText())).append('"'); }
                record.append("/>");
            }
            record.append("<metadata>").append(ExportXml.fragment(document)).append("</metadata></record>");
            return new Prepared(record.toString().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) { throw new RecordFailure(e.getClass().getSimpleName() + ": " + e.getMessage(), e); }
    }
    private static ObjectNode compact(ObjectNode envelope) {
        ObjectNode result = ExportJson.object();
        for (String key : List.of("network", "catalogId", "identifier"))
            result.set(key, envelope.path("source").path(key));
        result.set("metadataHash", envelope.path("input").path("metadataHash"));
        if (envelope.has("data")) result.set("data", envelope.get("data"));
        return result;
    }
    private static String selectedHash(ExportCatalogReader.Row row, String variant) {
        return variant.equals("original") ? row.originalHash() : row.publishedHash();
    }
    private static ObjectNode envelope(String exportId, ExportSourceResolver.Source source, ExportCatalogReader.Row row, String variant) {
        ObjectNode node = ExportJson.object(); node.put("exportId", exportId).put("recordKey", source.acronym() + "_" + row.id());
        node.putObject("source").put("network", source.acronym()).put("catalogId", row.id()).put("identifier", row.identifier())
                .put("snapshotRef", source.reference()).put("originalMetadataHash", row.originalHash());
        node.putObject("input").put("variant", variant).put("metadataHash", selectedHash(row, variant));
        return node;
    }
    private static ObjectNode manifest(String exportId, ExportRequest request, ExportSourceResolver.Selection selection) {
        ObjectNode node = ExportJson.object();
        node.put("contractVersion", 2).put("exportId", exportId).put("canonicalizer", "export-json-v1")
                .put("status", "RUNNING").put("startedAt", Instant.now().toString()).put("xmlRetention", "references-only");
        ObjectNode options = node.putObject("options");
        options.put("variant", request.variant()).put("format", request.format()).put("layout", request.layout())
                .put("partitionBy", request.partitionBy()).put("maxRecords", request.recordLimit()).put("maxBytes", request.byteLimit())
                .put("compression", request.compression()).put("validOnly", request.validOnly()).put("allNetworks", request.allNetworks());
        options.set("networks", ExportJson.JSON.valueToTree(request.networks()));
        ArrayNode sources = node.putArray("sources"); selection.sources().forEach(source -> sources.add(source.provenance()));
        node.set("skippedSources", selection.skipped()); return node;
    }
    private static final class RecordFailure extends Exception {
        RecordFailure(String message) { super(message); }
        RecordFailure(String message, Throwable cause) { super(message, cause); }
    }
}
