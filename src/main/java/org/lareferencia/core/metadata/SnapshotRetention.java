package org.lareferencia.core.metadata;

import java.util.List;

/** Both cleanup actions use the same network boundary and keep the same snapshots. */
public record SnapshotRetention(Long networkId, List<Long> protectedIds) {

    /** Without a valid baseline, neither cleanup action may delete anything. */
    public static SnapshotRetention select(ISnapshotStore store, Long networkId) {
        if (networkId == null) throw new IllegalArgumentException("A network ID is required");
        Long valid = store.findLastGoodKnownSnapshot(networkId);
        if (valid == null) return new SnapshotRetention(networkId, List.of());
        Long harvested = store.findLastHarvestingSnapshot(networkId);
        return new SnapshotRetention(networkId, harvested == null || harvested.equals(valid)
                ? List.of(valid) : List.of(valid, harvested));
    }

    public List<SnapshotMetadata> protectedSnapshots(ISnapshotStore store) {
        if (protectedIds.isEmpty()) throw new IllegalStateException("No valid snapshot for network " + networkId);
        return protectedIds.stream().map(id -> requireSnapshot(store, id)).toList();
    }

    /** Never resolve a missing or foreign snapshot to a filesystem namespace. */
    public SnapshotMetadata requireSnapshot(ISnapshotStore store, Long id) {
        SnapshotMetadata snapshot = store.getSnapshotMetadata(id);
        if (snapshot == null || !id.equals(snapshot.getSnapshotId()) || snapshot.getNetwork() == null
                || !networkId.equals(snapshot.getNetwork().getId())
                || snapshot.getNetwork().getAcronym() == null || snapshot.getNetwork().getAcronym().isBlank()) {
            throw new IllegalStateException("Cannot resolve snapshot " + id + " for network " + networkId);
        }
        return snapshot;
    }
}
