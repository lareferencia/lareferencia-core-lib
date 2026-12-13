package org.lareferencia.core.export;

import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;

/** Only a complete export with the same selection can describe the previous population. */
record ExportBaseline(Path index, boolean incremental, long active, long included) {
    static ExportBaseline read(Path directory, ObjectNode target) throws Exception {
        Path root = directory.toRealPath();
        Path manifest = root.resolve("manifest.json");
        ObjectNode base = readManifest(manifest);
        require(base.path("contractVersion").asInt() == 2 && "COMPLETE".equals(base.path("status").asText())
                && !base.path("exportId").asText("").isBlank() && base.at("/counts/errors").asLong(-1) == 0,
                "expected a COMPLETE v2 export without errors");
        for (String option : List.of("variant", "validOnly")) {
            require(base.path("options").path(option).equals(target.path("options").path(option)), option + " differs");
        }
        require(networks(base).equals(networks(target)), "networks differ");
        require(base.path("mappingHash").equals(target.path("mappingHash")), "mappingHash differs");
        if (target.has("mappingHash")) {
            Path mapping = verified(root, base, "mapping.json");
            require(XoaiExportMapping.canonicalHash(ExportJson.JSON.readTree(mapping.toFile()))
                    .equals(base.get("mappingHash").textValue()), "mapping.json differs from mappingHash");
        } else {
            require("xml".equals(base.at("/options/format").asText()), "expected an XML base");
        }

        // Never fall back to a delta's sparse records.sqlite if the inventory is missing.
        boolean delta = base.has("incremental");
        require(delta == base.path("files").has("inventory.sqlite") && delta == Files.exists(root.resolve("inventory.sqlite"))
                && (!delta || base.at("/incremental/version").asInt() == 1), "invalid incremental inventory");
        Path index = verified(root, base, delta ? "inventory.sqlite" : "records.sqlite");
        long active = base.at(delta ? "/incremental/active" : "/counts/attempted").asLong(-1);
        long included = base.at(delta ? "/incremental/current" : "/counts/exported").asLong(-1);
        require(included >= 0 && active >= included, "invalid population counts");

        ObjectNode info = target.putObject("incremental").put("version", 1)
                .put("baseExportId", base.get("exportId").textValue()).put("baseManifestHash", ExportJson.hash(manifest));
        var sources = info.putArray("baseSources");
        for (JsonNode source : base.path("sources")) {
            sources.addObject().put("network", source.get("network").textValue())
                    .set("internalSnapshotId", source.get("internalSnapshotId"));
        }
        return new ExportBaseline(index, delta, active, included);
    }

    private static Set<String> networks(JsonNode manifest) {
        Set<String> networks = new HashSet<>();
        require(manifest.path("sources").isArray(), "invalid source list");
        require(manifest.path("skippedSources").isEmpty(), "a source has no LGK");
        for (JsonNode source : manifest.path("sources")) {
            String name = source.path("network").asText("");
            require(!name.isBlank() && networks.add(name), "invalid source list");
        }
        require(!networks.isEmpty(), "empty source list");
        return networks;
    }

    private static Path verified(Path root, JsonNode base, String name) throws Exception {
        Path path = root.resolve(name);
        JsonNode entry = base.path("files").path(name);
        require(Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                && Files.size(path) == entry.path("bytes").asLong(-1)
                && ExportJson.hash(path).equals(entry.path("sha256").asText()), "missing or corrupt " + name);
        return path;
    }

    // Per-record XML exports can list millions of files. Retain only the entries we consume.
    private static ObjectNode readManifest(Path path) throws Exception {
        ObjectNode result = ExportJson.object();
        try (var parser = ExportJson.JSON.getFactory().createParser(path.toFile())) {
            parser.enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
            require(parser.nextToken() == JsonToken.START_OBJECT, "invalid manifest");
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String name = parser.currentName();
                parser.nextToken();
                if (!name.equals("files")) {
                    result.set(name, ExportJson.JSON.readTree(parser));
                    continue;
                }
                require(parser.currentToken() == JsonToken.START_ARRAY, "invalid files list");
                ObjectNode files = result.putObject("files");
                while (parser.nextToken() == JsonToken.START_OBJECT) {
                    JsonNode file = ExportJson.JSON.readTree(parser);
                    String key = file.path("path").asText();
                    if (key.equals("records.sqlite") || key.equals("inventory.sqlite") || key.equals("mapping.json")) {
                        require(!files.has(key), "duplicate " + key);
                        files.set(key, file);
                    }
                }
                require(parser.currentToken() == JsonToken.END_ARRAY, "invalid file entry");
            }
            require(parser.currentToken() == JsonToken.END_OBJECT && parser.nextToken() == null, "invalid manifest");
        }
        return result;
    }

    private static void require(boolean valid, String message) {
        if (!valid) throw new IllegalArgumentException("--since-export: " + message);
    }
}
