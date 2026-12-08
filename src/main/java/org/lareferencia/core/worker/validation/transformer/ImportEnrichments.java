package org.lareferencia.core.worker.validation.transformer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.*;
import org.lareferencia.core.worker.validation.*;
import java.util.*;
import java.nio.file.Path;
import org.lareferencia.core.util.PathUtils;

@ValidatorRuleMeta(
        category = "enrichment",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Seleccioná la edición SQLite de enriquecimientos publicada para la red. En cada correspondencia indicá el productor, el campo publicado y la propiedad que se leerá. Podés indicar un destino XOAI. Se buscan las filas del registro y de su versión original cosechada.",
                    example = "Para importar una clasificación, asigná la propiedad value del origen dc.subject.ford al destino dc.subject.ford. Si la edición devuelve Engenharia y ese valor ya existe, se conserva sin duplicarlo."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Select the network’s published SQLite enrichment edition. For each mapping, enter the producer, published field and property to read. You can specify an XOAI destination. Rows are looked up for the record and its original harvested version.",
                    example = "To import a classification, map the value property of source dc.subject.ford to destination dc.subject.ford. If the edition returns Engenharia and that value is present, it is retained without duplication."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Selecione a edição SQLite de enriquecimentos publicada para a rede. Em cada correspondência, indique o produtor, o campo publicado e a propriedade a ler. Pode indicar um destino XOAI. A regra procura os enriquecimentos associados à versão original do registo nessa colheita.",
                    example = "Para importar uma classificação, associe a propriedade value da origem dc.subject.ford ao destino dc.subject.ford. Se a edição devolver Engenharia e o valor já existir, conserva-se sem duplicação.")
        })
public class ImportEnrichments extends AbstractTransformerRule {
    private static final ObjectMapper JSON = new ObjectMapper();
    @Getter @Setter @SchemaProperty(order = 1) private String filename;
    @Getter @Setter @SchemaProperty(order = 2) private List<EnrichmentMapping> mappings = new ArrayList<>();
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
    @Getter @Setter @SchemaProperty(order = 3) private List<EnrichmentGroup> groups = new ArrayList<>();
    private transient SQLiteEnrichmentEdition edition;

    @Getter @Setter
    public static class EnrichmentMapping {
        @SchemaProperty(order = 1, required = true) private String producer;
        @SchemaProperty(order = 2, required = true) private String source;
        @SchemaProperty(order = 3, defaultValue = "value") private String property = "value";
        @SchemaProperty(order = 4) private String destination;
        boolean accepts(SQLiteEnrichmentEdition.Row row) {
            return source.equals(row.target()) && (producer == null || producer.isBlank() || producer.equals(row.producer()));
        }

        String selectedProperty() {
            return property == null || property.isBlank() ? "value" : property;
        }

        String target() { return destination == null || destination.isBlank() ? source : destination; }
    }

    @Override
    public void validateConfiguration() {
        if (filename == null || filename.isBlank() || !filename.matches("[^/\\\\]+") || filename.equals(".") || filename.equals(".."))
            throw new IllegalArgumentException("Expected a simple SQLite filename");
        if (mappings == null || groups == null || (mappings.isEmpty() && groups.isEmpty()))
            throw new IllegalArgumentException("Expected mappings or conditional groups");
        for (var group : groups) {
            if (group == null) throw new IllegalArgumentException("Empty enrichment group");
            group.validate();
        }
        for (EnrichmentMapping mapping : mappings) {
            if (mapping == null || mapping.source == null || mapping.source.isBlank() || !mapping.target().matches("[\\w-]+(?:\\.[\\w-]+){2}"))
                throw new IllegalArgumentException("Expected source and qualified XOAI destination");
        }
    }

    @Override
    public void validateDraft() {
        for (int i = 0; i < mappings.size(); i++) {
            String producer = mappings.get(i).producer;
            if (producer == null || producer.isBlank())
                throw new IllegalArgumentException("Expected producer in mapping " + (i + 1));
        }
    }

    @Override
    public void preview(Path store, SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) throws Exception {
        String network = snapshot.getNetwork().getAcronym();
        Path file = store.resolve(PathUtils.sanitizeNetworkAcronym(network)).resolve("enrichments").resolve(filename);
        try (var previewEdition = new SQLiteEnrichmentEdition(file, network)) {
            bind(previewEdition);
            transform(snapshot, record, metadata);
        } finally {
            bind(null);
        }
    }

    public void bind(SQLiteEnrichmentEdition edition) { this.edition = edition; }

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) throws ValidationException {
        if (edition == null) throw new ValidationException("Enrichment rule has not been initialized");
        boolean changed = false;
        try {
            var rows = edition.read(record.getId(), record.getOriginalMetadataHash());
            for (EnrichmentMapping mapping : mappings) {
                for (var row : rows) {
                    if (!mapping.accepts(row)) continue;
                    JsonNode value = JSON.readTree(row.content()).path(mapping.selectedProperty());
                    if (!value.isValueNode() || value.isNull() || value.asText().isBlank()) continue;
                    if (!metadata.containsFieldValue(mapping.target(), value.asText())) {
                        metadata.addFieldOcurrence(mapping.target(), value.asText());
                        changed = true;
                    }
                }
            }
            for (var group : groups) changed |= group.apply(rows, metadata);
            return changed;
        } catch (Exception e) { throw new ValidationException("Reading " + filename + " for " + record.getId(), e); }
    }
}
