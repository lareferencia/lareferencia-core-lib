/*
 * Copyright (c) 2013-2026. LA Referencia / Red CLARA and others
 */
package org.lareferencia.core.worker.management;

import java.util.concurrent.CancellationException;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.metadata.ISnapshotStore;
import org.lareferencia.core.metadata.MetadataOrphanAnalysisService;
import org.lareferencia.core.metadata.SnapshotRetention;
import org.lareferencia.core.service.management.SnapshotLogService;
import org.lareferencia.core.worker.BaseWorker;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.springframework.beans.factory.annotation.Autowired;

import lombok.Getter;
import lombok.Setter;

/**
 * Deletes unreferenced entries from a network metadata store.
 * The last good-known and last harvested snapshots are always retained.
 */
public class MetadataOrphanCleanupWorker extends BaseWorker<NetworkRunningContext> {
    private static final Logger logger = LogManager.getLogger(MetadataOrphanCleanupWorker.class);

    @Autowired private ISnapshotStore snapshotStore;
    @Autowired private SnapshotLogService snapshotLogService;
    @Autowired private MetadataOrphanAnalysisService metadataOrphans;

    /** Maximum metadata hashes inspected in one run. */
    @Getter @Setter private long maxMetadataEntries = MetadataOrphanAnalysisService.DEFAULT_MAX_ENTRIES;
    /** Maximum unreferenced hashes deleted in one run. */
    @Getter @Setter private long maxDeletes = MetadataOrphanAnalysisService.DEFAULT_MAX_DELETES;
    /** Number of scanned or deleted hashes between progress messages. */
    @Getter @Setter private long progressEvery = 10_000L;
    private volatile String status = "Waiting";

    @Override
    public String toString() { return "Metadata cleanup"; }

    @Override
    public String getStatus() { return status; }

    @Override
    public void run() {
        Network network = runningContext.getNetwork();
        if (isCancellationRequested()) {
            status = "Cancelled before cleanup";
            return;
        }
        var retention = SnapshotRetention.select(snapshotStore, network.getId());
        var protectedIds = retention.protectedIds();
        if (protectedIds.isEmpty()) {
            status = "Skipped: no valid snapshot";
            logger.warn("Metadata cleanup skipped for {}: no last good-known snapshot", network.getAcronym());
            return;
        }

        try {
            validateProgressInterval();
            status = "Preparing metadata cleanup";
            logInfo(protectedIds, ("Starting metadata cleanup for %s: protectedSnapshots=%s, "
                    + "maxMetadataEntries=%d, maxDeletes=%d, progressEvery=%d")
                    .formatted(network.getAcronym(), protectedIds, maxMetadataEntries, maxDeletes, progressEvery));
            var protectedSnapshots = retention.protectedSnapshots(snapshotStore);
            long[] lastReported = { -1L };
            var result = metadataOrphans.cleanup(protectedSnapshots, maxMetadataEntries, maxDeletes, progress -> {
                status = status(progress);
                long completed = "DELETING".equals(progress.stage()) ? progress.deleted() : progress.metadataEntriesScanned();
                if (logger.isDebugEnabled() && ("COMPLETED".equals(progress.stage())
                        || completed == 0 || completed - lastReported[0] >= progressEvery)) {
                    logger.debug("Metadata cleanup progress for {}: {}", network.getAcronym(), status);
                    lastReported[0] = completed;
                }
            }, this::isCancellationRequested);
            status = "Completed: " + result.deleted() + " metadata entries deleted";
            logInfo(protectedIds, ("Metadata cleanup completed for %s: scanned=%d, candidates=%d, "
                    + "deleted=%d, scanLimitReached=%b, deleteLimitReached=%b")
                    .formatted(network.getAcronym(), result.metadataEntriesScanned(), result.orphanCandidates(),
                            result.deleted(), result.scanLimitReached(), result.deleteLimitReached()));
        } catch (CancellationException cancelled) {
            if (!isCancellationRequested()) throw cancelled;
            status = "Cancelled: " + status;
            logger.info("Metadata cleanup for {}: {}", network.getAcronym(), status);
        } catch (Exception exception) {
            status = "Failed: " + exception.getMessage();
            String message = "Metadata cleanup failed for " + network.getAcronym() + ": " + exception.getMessage();
            logger.error(message, exception);
            addSnapshotLog(protectedIds, "ERROR: " + message);
            throw new IllegalStateException("Metadata cleanup failed for " + network.getAcronym(), exception);
        }
    }

    private void logInfo(List<Long> snapshotIds, String message) {
        logger.info(message);
        addSnapshotLog(snapshotIds, "INFO: " + message);
    }

    private void addSnapshotLog(List<Long> snapshotIds, String message) {
        for (Long snapshotId : snapshotIds) {
            snapshotLogService.addEntry(snapshotId, message);
        }
    }

    private void validateProgressInterval() {
        if (progressEvery < 1) throw new IllegalArgumentException("progressEvery must be greater than zero");
    }

    private String status(MetadataOrphanAnalysisService.MetadataOrphanCleanupProgress progress) {
        return switch (progress.stage()) {
            case "SCANNING" -> "Scanning " + progress.metadataEntriesScanned() + "/" + progress.maxMetadataEntries()
                    + " hashes; " + progress.orphanCandidates() + " candidates";
            case "DELETING" -> "Deleting " + progress.deleted() + "/" + Math.min(progress.orphanCandidates(), progress.maxDeletes())
                    + " orphan metadata entries";
            default -> "Completed: " + progress.deleted() + " metadata entries deleted";
        };
    }
}
