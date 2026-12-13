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
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Definí un umbral positivo en bytes y la lista de campos XOAI que se pueden retirar. La regla mide el XML serializado en UTF-8 y retira los campos indicados solo cuando el tamaño supera el umbral.",
                    example = "Con umbral 100000 y campo dc.description.abstract, un XML de 100001 bytes pierde sus resúmenes. Uno de exactamente 100000 los conserva."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Set a positive byte threshold and list the XOAI fields to remove. The rule measures the serialized XML in UTF-8 and removes the listed fields only when the size exceeds the threshold.",
                    example = "With threshold 100000 and field dc.description.abstract, a 100001-byte XML document loses its abstracts. A document of exactly 100000 bytes retains them."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Defina um limite positivo em bytes e indique os campos XOAI que podem ser retirados. A regra mede o XML serializado em UTF-8 e retira os campos indicados apenas quando o tamanho ultrapassa o limite.",
                    example = "Com limite 100000 e campo dc.description.abstract, um XML com 100001 bytes perde os resumos. Um documento com exatamente 100000 bytes conserva-os.")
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
