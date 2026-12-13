package org.lareferencia.core.metadata;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.lareferencia.core.domain.NetworkSnapshot;
import org.lareferencia.core.domain.SnapshotStatus;
import org.lareferencia.core.repository.jpa.NetworkSnapshotRepository;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SnapshotRetentionTest {
    @Test
    void aSingleSnapshotCanServeBothRoles() {
        var store = mock(ISnapshotStore.class);
        when(store.findLastGoodKnownSnapshot(7L)).thenReturn(11L);
        when(store.findLastHarvestingSnapshot(7L)).thenReturn(11L);
        assertEquals(List.of(11L), SnapshotRetention.select(store, 7L).protectedIds());
    }

    @Test
    void anotherNetworksSnapshotIsRejected() {
        var store = mock(ISnapshotStore.class);
        when(store.findLastGoodKnownSnapshot(7L)).thenReturn(11L);
        var foreign = new SnapshotMetadata(11L);
        var info = new SnapshotMetadata.NetworkInfo();
        info.setId(8L);
        info.setAcronym("OTHER");
        ReflectionTestUtils.setField(foreign, "network", info);
        when(store.getSnapshotMetadata(11L)).thenReturn(foreign);
        assertThrows(IllegalStateException.class, () -> SnapshotRetention.select(store, 7L).protectedSnapshots(store));
    }

    @Test
    void retirementKeepsTheValidHistoryRowAndItsCounters() {
        var repository = mock(NetworkSnapshotRepository.class);
        var store = new SnapshotStoreSQLImpl();
        ReflectionTestUtils.setField(store, "snapshotRepository", repository);
        var row = new NetworkSnapshot();
        row.setStatus(SnapshotStatus.VALID);
        row.setSize(55);
        row.setValidSize(33);
        row.setTransformedSize(22);
        when(repository.findById(1L)).thenReturn(Optional.of(row));
        store.cleanSnapshotData(1L);
        verify(repository).save(row);
        verify(repository, never()).delete(row);
        assertTrue(row.isDeleted());
        assertEquals(SnapshotStatus.VALID, row.getStatus());
        assertEquals(55, row.getSize());
        assertEquals(33, row.getValidSize());
        assertEquals(22, row.getTransformedSize());
        assertThrows(IllegalStateException.class, () -> store.cleanSnapshotData(2L));
    }
}
