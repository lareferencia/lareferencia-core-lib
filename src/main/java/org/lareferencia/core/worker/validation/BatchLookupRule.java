package org.lareferencia.core.worker.validation;

import java.util.List;
import org.lareferencia.core.metadata.SnapshotMetadata;

/** Optional prefetch for rules that would otherwise query a data source per record. */
public interface BatchLookupRule {
    void prepareBatch(SnapshotMetadata snapshot, List<String> identifiers);
    void clearBatch();
}
