package org.lareferencia.core.worker.validation.transformer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Getter;
import org.lareferencia.core.domain.IOAIRecord;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.worker.validation.AbstractTransformerRule;
import org.lareferencia.core.worker.validation.SchemaProperty;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;

@Getter
@ValidatorRuleMeta(
        category = "cleanup",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es", example = "Definí el umbral en bytes UTF-8 y los campos que se retiran cuando el XML supera ese tamaño."),
            @ValidatorRuleMeta.Documentation(language = "en", example = "Set a UTF-8 byte limit and list the fields to remove when the XML exceeds that size."),
            @ValidatorRuleMeta.Documentation(language = "pt", example = "Defina o limite em bytes UTF-8 e os campos a remover quando o XML ultrapassa esse tamanho.")
        })
public class ReduceRecordsBySizeRule extends AbstractTransformerRule {
    @SchemaProperty(order = 1)
    private final long maxRecordSizeBytes;
    @SchemaProperty(order = 2)
    private final List<String> fieldsToRemove;

    @JsonCreator
    public ReduceRecordsBySizeRule(@JsonProperty(value = "maxRecordSizeBytes", required = true) long maxRecordSizeBytes,
                                   @JsonProperty(value = "fieldsToRemove", required = true) List<String> fieldsToRemove) {
        if (maxRecordSizeBytes < 1) throw new IllegalArgumentException("maxRecordSizeBytes must be positive");
        this.maxRecordSizeBytes = maxRecordSizeBytes;
        this.fieldsToRemove = List.copyOf(fieldsToRemove);
    }

    @Override
    public boolean transform(SnapshotMetadata snapshot, IOAIRecord record, OAIRecordMetadata metadata) {
        return metadata.toString().getBytes(StandardCharsets.UTF_8).length > maxRecordSizeBytes
                && ReduceHeavyRecords.removeFields(metadata, fieldsToRemove);
    }
}
