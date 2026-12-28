package org.lareferencia.core.service.management;

import java.util.HashMap;
import java.util.List;
import java.util.Set;

import org.lareferencia.core.domain.IndexingResult;
import org.lareferencia.core.domain.SnapshotIndexingResults;
import org.lareferencia.core.domain.SnapshotIndexStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;

/**
 * The only writer of snapshot indexing columns. Reads bypass SnapshotStore's
 * cache; short row locks preserve results from different workers. Completion has
 * its own transaction so a failed or cancelled page cannot roll its result back.
 */
@Service
public class SnapshotIndexingService {
    @PersistenceContext private EntityManager entityManager;
    private final ObjectMapper mapper;

    public SnapshotIndexingService(ObjectMapper mapper) { this.mapper = mapper; }

    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public long generation(Long snapshotId) {
        return read(snapshotId, false).generation();
    }

    /** A legacy summary cannot prove that a particular indexer ran. */
    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public SnapshotIndexStatus workerStatus(Long snapshotId, String worker) {
        IndexingResult result = workerResult(snapshotId, worker);
        return result == null ? SnapshotIndexStatus.UNKNOWN : result.status();
    }

    @Transactional(readOnly = true)
    public IndexingResult workerResult(Long snapshotId, String worker) {
        SnapshotIndexingResults state = find(snapshotId, false);
        return state == null ? null : state.results().get(worker);
    }

    /**
     * Commit invalidation before sending the delete. A retry of the latest snapshot
     * checks its parent, while the next snapshot will check the latest one.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void invalidateForUnindex(Long snapshotId, Long parentId, Set<String> workers) {
        if (parentId != null && !parentId.equals(snapshotId)) removeSuccesses(parentId, workers);
        removeSuccesses(snapshotId, workers);
    }

    private void removeSuccesses(Long snapshotId, Set<String> workers) {
        SnapshotIndexingResults state = find(snapshotId, true);
        if (state == null) return;
        var remaining = new HashMap<>(state.results());
        boolean changed = remaining.entrySet().removeIf(entry ->
                workers.contains(entry.getKey()) && entry.getValue().status() == SnapshotIndexStatus.INDEXED);
        if (changed) write(snapshotId, new SnapshotIndexingResults(state.generation(), remaining));
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean record(Long snapshotId, long generation, String workerBeanName, IndexingResult result) {
        if (workerBeanName == null || workerBeanName.isBlank()) {
            throw new IllegalArgumentException("The indexing worker bean name is required");
        }
        SnapshotIndexingResults state = read(snapshotId, true);
        if (state.generation() != generation) return false; // Revalidation cleared this attempt's results.
        write(snapshotId, state.withResult(workerBeanName, result));
        return true;
    }

    /** Joins the validation transaction: rollback preserves both counts and results. */
    @Transactional
    public SnapshotIndexingResults reset(Long snapshotId) {
        SnapshotIndexingResults state = read(snapshotId, true).reset();
        write(snapshotId, state);
        return state;
    }

    /** Compatibility for callers that do not yet supply a worker identity. */
    @Transactional
    public SnapshotIndexStatus markLegacyAsIndexed(Long snapshotId) {
        SnapshotIndexingResults state = read(snapshotId, true);
        SnapshotIndexStatus status = state.results().isEmpty() ? SnapshotIndexStatus.INDEXED : state.summary();
        entityManager.createNativeQuery("update networksnapshot set indexstatus = :status where id = :id")
                .setParameter("status", status.ordinal()).setParameter("id", snapshotId).executeUpdate();
        return status;
    }

    private SnapshotIndexingResults read(Long snapshotId, boolean lock) {
        SnapshotIndexingResults state = find(snapshotId, lock);
        if (state == null) throw new IllegalArgumentException("Snapshot not found: " + snapshotId);
        return state;
    }

    private SnapshotIndexingResults find(Long snapshotId, boolean lock) {
        List<?> rows = entityManager.createNativeQuery("select cast(indexing_results as text) from networksnapshot"
                + " where id = :id" + (lock ? " for update" : ""))
                .setParameter("id", snapshotId).getResultList();
        if (rows.isEmpty()) return null;
        if (rows.get(0) == null) return SnapshotIndexingResults.empty();
        try {
            return mapper.readValue(rows.get(0).toString(), SnapshotIndexingResults.class);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Invalid indexing results for snapshot " + snapshotId, error);
        }
    }

    private void write(Long snapshotId, SnapshotIndexingResults state) {
        try {
            entityManager.createNativeQuery("update networksnapshot set indexing_results = cast(:results as jsonb),"
                    + " indexstatus = :status where id = :id")
                    .setParameter("results", mapper.writeValueAsString(state))
                    .setParameter("status", state.summary().ordinal()).setParameter("id", snapshotId).executeUpdate();
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot serialize indexing results", error);
        }
    }
}
