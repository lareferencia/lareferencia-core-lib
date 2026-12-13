package org.lareferencia.core.metadata;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import org.lareferencia.core.repository.catalog.CatalogDatabaseManager;
import org.lareferencia.core.repository.validation.ValidationDatabaseManager;
import org.lareferencia.core.repository.catalog.OAIRecord;
import org.lareferencia.core.repository.catalog.OAIRecordCatalogRepository;
import org.lareferencia.core.repository.validation.RecordValidationRepository;
import org.lareferencia.core.repository.validation.ValidationRecord;
import org.springframework.stereotype.Service;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;

/** Reachability analysis and bounded cleanup for one metadata-store namespace (one network). */
@Service
public class MetadataOrphanAnalysisService {
    public static final long DEFAULT_MAX_ENTRIES = 5_000_000L;
    public static final long DEFAULT_MAX_DELETES = 1_000_000L;
    private static final double FALSE_POSITIVE_PROBABILITY = 0.01d;
    private final IMetadataStore metadataStore;
    private final CatalogDatabaseManager catalogDatabases;
    private final ValidationDatabaseManager validationDatabases;
    private final OAIRecordCatalogRepository oaiRecords;
    private final RecordValidationRepository validationRecords;

    public MetadataOrphanAnalysisService(IMetadataStore metadataStore, OAIRecordCatalogRepository oaiRecords,
            RecordValidationRepository validationRecords, CatalogDatabaseManager catalogDatabases,
            ValidationDatabaseManager validationDatabases) {
        this.metadataStore = metadataStore;
        this.oaiRecords = oaiRecords;
        this.validationRecords = validationRecords;
        this.catalogDatabases = catalogDatabases;
        this.validationDatabases = validationDatabases;
    }

    public MetadataOrphanAnalysis analyze(List<SnapshotMetadata> protectedSnapshots)
            throws IOException, MetadataRecordStoreException {
        var references = loadReferences(protectedSnapshots, () -> false);
        AtomicLong scanned = new AtomicLong();
        AtomicLong candidates = new AtomicLong();
        metadataStore.forEachHash(protectedSnapshots.get(0), hash -> {
            if (Thread.currentThread().isInterrupted()) throw new CancellationException();
            scanned.incrementAndGet();
            if (!references.hashes().mightContain(hash)) candidates.incrementAndGet();
        });
        return new MetadataOrphanAnalysis(protectedSnapshots.stream().map(SnapshotMetadata::getSnapshotId).toList(),
                references.originals(), references.published(), scanned.get(), candidates.get(), FALSE_POSITIVE_PROBABILITY);
    }

    /**
     * Removes only metadata hashes that are not referenced by the protected snapshots.
     * Candidates are collected before deletion so SQL-backed stores never mutate a table
     * while its hash cursor is open. Both limits are mandatory safeguards and are
     * intentionally controlled by the installation-wide worker configuration.
     */
    public MetadataOrphanCleanup cleanup(List<SnapshotMetadata> protectedSnapshots, long maxMetadataEntries,
            long maxDeletes) throws IOException, MetadataRecordStoreException {
        return cleanup(protectedSnapshots, maxMetadataEntries, maxDeletes, null);
    }

    /** Same cleanup operation with optional progress notifications for a worker UI. */
    public MetadataOrphanCleanup cleanup(List<SnapshotMetadata> protectedSnapshots, long maxMetadataEntries,
            long maxDeletes, Consumer<MetadataOrphanCleanupProgress> progress) throws IOException, MetadataRecordStoreException {
        return cleanup(protectedSnapshots, maxMetadataEntries, maxDeletes, progress, () -> false);
    }

    /** Cancellation during preparation discards all candidates. Committed deletes cannot be undone. */
    public MetadataOrphanCleanup cleanup(List<SnapshotMetadata> protectedSnapshots, long maxMetadataEntries,
            long maxDeletes, Consumer<MetadataOrphanCleanupProgress> progress, BooleanSupplier cancelled)
            throws IOException, MetadataRecordStoreException {
        if (maxMetadataEntries < 1 || maxDeletes < 1)
            throw new IllegalArgumentException("Metadata cleanup limits must be greater than zero");
        var references = loadReferences(protectedSnapshots, cancelled);
        AtomicLong scanned = new AtomicLong();
        AtomicLong candidates = new AtomicLong();
        AtomicBoolean scanLimitReached = new AtomicBoolean(false);
        List<String> deletions = new ArrayList<>();
        notify(progress, "SCANNING", 0, 0, 0, maxMetadataEntries, maxDeletes);
        try {
            metadataStore.forEachHash(protectedSnapshots.get(0), hash -> {
                checkCancellation(cancelled);
                if (scanned.get() >= maxMetadataEntries) throw new ScanLimitReachedException();
                scanned.incrementAndGet();
                if (!references.hashes().mightContain(hash)) {
                    long candidate = candidates.incrementAndGet();
                    if (candidate <= maxDeletes) deletions.add(hash);
                }
                notify(progress, "SCANNING", scanned.get(), candidates.get(), 0, maxMetadataEntries, maxDeletes);
            });
        } catch (ScanLimitReachedException ignored) {
            scanLimitReached.set(true);
        }

        checkCancellation(cancelled);
        AtomicLong deleted = new AtomicLong();
        SnapshotMetadata namespace = protectedSnapshots.get(0);
        notify(progress, "DELETING", scanned.get(), candidates.get(), 0, maxMetadataEntries, maxDeletes);
        for (String hash : deletions) {
            checkCancellation(cancelled);
            if (metadataStore.deleteMetadata(namespace, hash)) deleted.incrementAndGet();
            notify(progress, "DELETING", scanned.get(), candidates.get(), deleted.get(), maxMetadataEntries, maxDeletes);
        }
        checkCancellation(cancelled);
        MetadataOrphanCleanup result = new MetadataOrphanCleanup(protectedSnapshots.stream().map(SnapshotMetadata::getSnapshotId).toList(),
                references.originals(), references.published(), scanned.get(), candidates.get(), deleted.get(),
                scanLimitReached.get(), candidates.get() > maxDeletes, maxMetadataEntries, maxDeletes,
                FALSE_POSITIVE_PROBABILITY);
        notify(progress, "COMPLETED", scanned.get(), candidates.get(), deleted.get(), maxMetadataEntries, maxDeletes);
        return result;
    }

    private void notify(Consumer<MetadataOrphanCleanupProgress> progress, String stage, long scanned, long candidates,
            long deleted, long maxMetadataEntries, long maxDeletes) {
        if (progress != null) progress.accept(new MetadataOrphanCleanupProgress(stage, scanned, candidates, deleted,
                maxMetadataEntries, maxDeletes));
    }

    private record References(BloomFilter<CharSequence> hashes, long originals, long published) {}

    /** Preview and deletion must both read every protected catalog before scanning the shared store. */
    private References loadReferences(List<SnapshotMetadata> snapshots, BooleanSupplier cancelled) throws IOException {
        if (snapshots == null || snapshots.isEmpty())
            throw new IllegalArgumentException("At least one protected snapshot is required");
        long count = 0;
        for (SnapshotMetadata snapshot : snapshots) {
            checkCancellation(cancelled);
            catalogDatabases.openSnapshotForRead(snapshot);
            validationDatabases.openSnapshotForRead(snapshot);
            try (var records = oaiRecords.streamAllRequired(snapshot)) {
                count += countRows(records, cancelled);
            }
            try (var records = validationRecords.streamAllRequired(snapshot.getSnapshotId())) {
                count += countRows(records, cancelled);
            }
        }

        BloomFilter<CharSequence> hashes = BloomFilter.create(Funnels.stringFunnel(StandardCharsets.UTF_8),
                Math.max(1L, count), FALSE_POSITIVE_PROBABILITY);
        long originals = 0;
        long published = 0;
        for (SnapshotMetadata snapshot : snapshots) {
            try (var records = oaiRecords.streamAllRequired(snapshot)) {
                originals += retain(records.map(OAIRecord::getOriginalMetadataHash), hashes, cancelled);
            }
            try (var records = validationRecords.streamAllRequired(snapshot.getSnapshotId())) {
                published += retain(records.map(ValidationRecord::getPublishedMetadataHash), hashes, cancelled);
            }
        }
        checkCancellation(cancelled);
        if (originals == 0 && published == 0) {
            throw new IOException("No metadata references were loaded from protected snapshots "
                    + snapshots.stream().map(SnapshotMetadata::getSnapshotId).toList());
        }
        return new References(hashes, originals, published);
    }

    private long countRows(Stream<?> records, BooleanSupplier cancelled) {
        return records.mapToLong(row -> {
            checkCancellation(cancelled);
            return 1L;
        }).sum();
    }

    private long retain(Stream<String> values, BloomFilter<CharSequence> hashes, BooleanSupplier cancelled) {
        return values.mapToLong(hash -> {
            checkCancellation(cancelled);
            if (hash == null || hash.isBlank()) return 0L;
            hashes.put(hash);
            return 1L;
        }).sum();
    }

    private void checkCancellation(BooleanSupplier cancelled) {
        if (Thread.currentThread().isInterrupted() || cancelled.getAsBoolean()) throw new CancellationException();
    }

    public record MetadataOrphanAnalysis(List<Long> protectedSnapshotIds, long oaiReferences,
            long validationReferences, long metadataEntriesScanned, long orphanCandidates,
            double falsePositiveProbability) { }

    public record MetadataOrphanCleanup(List<Long> protectedSnapshotIds, long oaiReferences,
            long validationReferences, long metadataEntriesScanned, long orphanCandidates, long deleted,
            boolean scanLimitReached, boolean deleteLimitReached, long maxMetadataEntries, long maxDeletes,
            double falsePositiveProbability) { }

    public record MetadataOrphanCleanupProgress(String stage, long metadataEntriesScanned, long orphanCandidates,
            long deleted, long maxMetadataEntries, long maxDeletes) { }

    private static final class ScanLimitReachedException extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }
}
