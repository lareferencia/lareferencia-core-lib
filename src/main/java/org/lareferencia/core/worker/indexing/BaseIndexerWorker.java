package org.lareferencia.core.worker.indexing;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.lareferencia.core.domain.IndexingResult;
import org.lareferencia.core.domain.OAIRecord;
import org.lareferencia.core.domain.SnapshotIndexStatus;
import org.lareferencia.core.metadata.ISnapshotStore;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.repository.validation.ValidationRecord;
import org.lareferencia.core.service.management.SnapshotIndexingService;
import org.lareferencia.core.service.management.SnapshotLogService;
import org.lareferencia.core.service.validation.ValidationManifestStore;
import org.lareferencia.core.util.IRecordFingerprintHelper;
import org.lareferencia.core.worker.BaseBatchWorker;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.lareferencia.core.worker.solr.RunningSolrException;
import org.springframework.beans.factory.BeanNameAware;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Records one terminal result even when a batch stops before postRun(). */
public abstract class BaseIndexerWorker extends BaseBatchWorker<ValidationRecord, NetworkRunningContext>
        implements BeanNameAware {
    @Autowired private SnapshotIndexingService indexingResults;
    @Autowired protected IRecordFingerprintHelper recordFingerprintHelper;
    @Autowired protected ISnapshotStore snapshotStore;
    @Autowired protected SnapshotLogService snapshotLogService;
    @Autowired private ValidationManifestStore validationManifestStore;
    private Map<String, String> indexerUrls = Map.of();
    private String indexerKey;
    private String configurationHash;
    private Long indexingSnapshotId;
    private long indexingGeneration;
    private boolean committed;

    @Override
    public final void setBeanName(String name) { indexerKey = name; }

    /** A shared prototype must never borrow another publication's incremental baseline. */
    protected final void useIndexProfile(String resultKey, String hash) {
        indexerKey = resultKey;
        configurationHash = hash;
    }

    /** Optional XML mapping from publisher bean names to their Solr cores. */
    public void setIndexerUrls(Map<String, String> indexerUrls) {
        this.indexerUrls = indexerUrls;
    }

    /** Only publishers in this XML group can share incremental state with the current worker. */
    protected void resolveIndexerUrls(String target, Map<String, String> configured) {
        var effective = new LinkedHashMap<>(indexerUrls);
        effective.replaceAll((bean, fallback) -> configured.getOrDefault(bean, fallback));
        effective.put(indexerKey, target);
        indexerUrls = effective;
    }

    /** Delete-only batches have no paginator, so BaseBatchWorker skips postRun(). */
    protected final void unindexNetwork(HttpSolrClient client, String networkField) {
        var deletion = new SolrNetworkDeletion(client, networkField, runningContext.getNetwork());
        try {
            deletion.delete(snapshotStore, indexingResults, indexerUrls);
            deletion.commitAndVerify();
        } catch (RunningSolrException failure) {
            throw new IllegalStateException(failure.getMessage(), failure);
        }
    }

    protected final void beginIndexing(Long snapshotId) {
        if (indexerKey == null || indexerKey.isBlank()) {
            throw new IllegalStateException("Indexing worker has no result key");
        }
        indexingGeneration = indexingResults.generation(snapshotId);
        indexingSnapshotId = snapshotId;
    }

    /** The SQLite delta describes one parent-to-child transition for this worker. */
    protected final boolean useDelta(SnapshotMetadata snapshot, String identity) {
        if (!isIncremental()) return false;
        String reason = fullRebuildReason(snapshot, identity);
        if (reason == null) return true;
        String message = "Full rebuild for " + indexerKey + " on snapshot " + snapshot.getSnapshotId()
                + " instead of incremental indexing: " + reason;
        LogManager.getLogger(getClass()).warn(message);
        snapshotLogService.addEntry(snapshot.getSnapshotId(), "WARN: " + message);
        return false;
    }

    private String fullRebuildReason(SnapshotMetadata snapshot, String identity) {
        if (identity == null || identity.isBlank()) return "missing Solr record identity";
        var manifest = validationManifestStore.read(snapshot);
        if (manifest.isEmpty()) return "missing or unreadable validation manifest";
        String scope = manifest.get().getScope();
        if (!"INCREMENTAL".equalsIgnoreCase(scope)) return "validation scope is " + scope;

        Long id = snapshot.getSnapshotId();
        Long parent = snapshotStore.getPreviousSnapshotId(id);
        if (parent == null || parent.equals(id)) return "missing or invalid parent snapshot";
        IndexingResult current = indexingResults.workerResult(id, indexerKey);
        if (current != null && current.status() == SnapshotIndexStatus.FAILED) {
            return "previous attempt on this snapshot failed";
        }
        IndexingResult previous = indexingResults.workerResult(parent, indexerKey);
        SnapshotIndexStatus status = previous == null ? SnapshotIndexStatus.UNKNOWN : previous.status();
        if (status != SnapshotIndexStatus.INDEXED) return "parent snapshot " + parent + " has status " + status;
        if (configurationHash != null && (!configurationHash.equals(previous.configurationHash())
                || current != null && !configurationHash.equals(current.configurationHash()))) {
            return "indexing configuration changed or was not recorded";
        }
        return null;
    }

    /** Use the catalog hash for both the XSLT parameter and fingerprint deletes. */
    protected final String fingerprint(ValidationRecord record) {
        return runningContext.getNetwork().getAcronym() + "_" + record.getIdentifierHash();
    }

    protected final String deleteIdentity(ValidationRecord record, SnapshotMetadata snapshot, String identity) {
        if ("fingerprint".equalsIgnoreCase(identity)) return fingerprint(record);
        OAIRecord source = new OAIRecord();
        source.setIdentifier(record.getIdentifier());
        return recordFingerprintHelper.getRecordIdValue(source, snapshot, identity);
    }

    protected final void indexingCommitted() { committed = true; }

    @Override
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public synchronized void run() {
        if (isCancellationRequested()) return; // A queued cancellation has no result.
        indexingSnapshotId = null;
        committed = false;
        try {
            super.run();
            if (indexingSnapshotId != null && !committed && !isCancellationRequested()
                    && getExecutionFailure() == null) recordExecutionFailure("Indexing did not complete its commit");
            // Flowable also needs an exception for failures handled inside processItem().
            if (getExecutionFailure() != null) throw new IllegalStateException(getExecutionFailure());
        } catch (RuntimeException | Error failure) {
            if (getExecutionFailure() == null) recordExecutionFailure(failure);
            throw failure;
        } finally {
            if (indexingSnapshotId != null) {
                String error = getExecutionFailure();
                if (error == null && isCancellationRequested()) error = "Indexing cancelled";
                if (error == null && !committed) error = "Indexing did not complete its commit";
                IndexingResult result = new IndexingResult(error == null ? SnapshotIndexStatus.INDEXED
                        : SnapshotIndexStatus.FAILED, runningContext.getActionKey(), Instant.now(), error, configurationHash);
                // Cancellation interrupts the runner. Persist its result before restoring that token.
                boolean interrupted = Thread.interrupted();
                try {
                    indexingResults.record(indexingSnapshotId, indexingGeneration, indexerKey, result);
                } catch (RuntimeException persistenceFailure) {
                    recordExecutionFailure(persistenceFailure);
                    throw persistenceFailure;
                } finally {
                    if (interrupted) Thread.currentThread().interrupt();
                }
            }
        }
    }
}
