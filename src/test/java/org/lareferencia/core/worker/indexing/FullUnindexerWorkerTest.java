package org.lareferencia.core.worker.indexing;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocumentList;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.metadata.ISnapshotStore;
import org.lareferencia.core.service.management.SnapshotIndexingService;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.springframework.test.util.ReflectionTestUtils;

class FullUnindexerWorkerTest {
    @Test
    void verifiesDeletionAfterCommitting() throws Exception {
        Probe worker = new Probe(12, 0);
        worker.run();
        assertEquals("Completed", worker.getStatus());
        assertEquals(List.of("count", "delete network_acronym_str:CU", "commit", "count"), worker.operations);
    }

    @Test
    void reportsFailureWhenDocumentsRemainAfterCommit() throws Exception {
        Probe worker = new Probe(12, 12);
        worker.run();
        assertTrue(worker.getStatus().startsWith("Failed:"));
        assertTrue(worker.getStatus().contains("12 documents remain"));
    }

    @Test
    void commitFailureDoesNotBecomeSuccessfulCompletion() throws Exception {
        Probe worker = new Probe(12, 0);
        worker.failCommit = true;
        worker.run();
        assertTrue(worker.getStatus().startsWith("Failed:"));
        assertTrue(worker.getStatus().contains("commit refused"));
        assertEquals(1, worker.operations.stream().filter("count"::equals).count());
    }

    @Test
    void invalidatesSharedCoreBeforeDeleteEvenIfCommitFails() throws Exception {
        Probe worker = new Probe(3, 0);
        worker.failCommit = true;
        var results = configureInvalidation(worker);
        doAnswer(call -> {
            assertEquals(List.of("count"), worker.operations);
            return null;
        }).when(results).invalidateForUnindex(anyLong(), anyLong(), anySet());
        worker.run();
        verify(results).invalidateForUnindex(102L, 101L, Set.of("frontend", "semantic"));
        assertTrue(worker.getStatus().startsWith("Failed:"));
    }

    @Test
    void invalidationFailurePreventsTheSolrDelete() throws Exception {
        Probe worker = new Probe(0, 0);
        var results = configureInvalidation(worker);
        doThrow(new IllegalStateException("database unavailable"))
                .when(results).invalidateForUnindex(anyLong(), anyLong(), anySet());
        worker.run();
        assertTrue(worker.getStatus().contains("database unavailable"));
        assertTrue(worker.getExecutionFailure().contains("database unavailable"));
        assertEquals(List.of("count"), worker.operations);
    }

    @Test
    void deleteOnlyBatchesCommitWithoutAPaginatorOrPublisherMap() throws Exception {
        var indexer = new IndexerWorker("http://localhost:8983/solr/oai");
        indexer.solrClient.close();
        indexer.setExecuteDeletion(true);
        indexer.setSolrNetworkIDField("network_acronym_str");
        var semantic = new SemanticIndexerWorker();
        semantic.setExecuteDeletion(true);
        semantic.setSolrNetworkIDField("network_acronym_str");
        for (BaseIndexerWorker worker : List.of(indexer, semantic)) {
            var probe = new Probe(3, 0);
            ReflectionTestUtils.setField(worker, "solrClient", probe.client());
            worker.setRunningContext(probe.getRunningContext());
            worker.run();
            assertEquals(List.of("count", "delete network_acronym_str:CU", "commit", "count"), probe.operations);
        }
    }

    @Test
    void failedBatchCommitIsReportedToTheTaskManager() throws Exception {
        var probe = new Probe(3, 0);
        probe.failCommit = true;
        var worker = new SemanticIndexerWorker();
        worker.setExecuteDeletion(true);
        worker.setSolrNetworkIDField("network_acronym_str");
        worker.setRunningContext(probe.getRunningContext());
        ReflectionTestUtils.setField(worker, "solrClient", probe.client());
        assertThrows(IllegalStateException.class, worker::run);
        assertTrue(worker.getExecutionFailure().contains("commit refused"));
    }

    private SnapshotIndexingService configureInvalidation(Probe worker) {
        var snapshots = mock(ISnapshotStore.class);
        when(snapshots.findLastGoodKnownSnapshot(any(Network.class))).thenReturn(102L);
        when(snapshots.getPreviousSnapshotId(102L)).thenReturn(101L);
        var results = mock(SnapshotIndexingService.class);
        ReflectionTestUtils.setField(worker, "snapshotStore", snapshots);
        ReflectionTestUtils.setField(worker, "indexingResults", results);
        worker.setIndexerUrls(Map.of("frontend", worker.getSolrUrl(), "semantic", worker.getSolrUrl(),
                "separate", "http://localhost:8983/solr/other"));
        return results;
    }

    private static class Probe extends FullUnindexerWorker {
        final List<String> operations = new ArrayList<>();
        boolean failCommit;

        HttpSolrClient client() {
            return solrClient;
        }

        Probe(long before, long after) throws Exception {
            super("http://localhost:8983/solr/biblio");
            solrClient.close();
            solrClient = mock(HttpSolrClient.class);
            when(solrClient.getBaseURL()).thenReturn(getSolrUrl());
            when(solrClient.deleteByQuery(anyString())).thenAnswer(call -> {
                operations.add("delete " + call.getArgument(0));
                return null;
            });
            when(solrClient.commit()).thenAnswer(call -> {
                operations.add("commit");
                if (failCommit) throw new IOException("commit refused");
                return null;
            });
            when(solrClient.query(any(SolrQuery.class))).thenAnswer(invocation -> {
                SolrQuery query = invocation.getArgument(0);
                assertEquals("network_acronym_str:CU", query.getQuery());
                assertEquals(0, query.getRows());
                long count = operations.isEmpty() ? before : after;
                operations.add("count");
                SolrDocumentList documents = new SolrDocumentList();
                documents.setNumFound(count);
                QueryResponse response = mock(QueryResponse.class);
                when(response.getResults()).thenReturn(documents);
                return response;
            });
            Network network = new Network();
            network.setAcronym("CU");
            this.runningContext = new NetworkRunningContext(network);
            setSolrNetworkIDField("network_acronym_str");
        }
    }
}
