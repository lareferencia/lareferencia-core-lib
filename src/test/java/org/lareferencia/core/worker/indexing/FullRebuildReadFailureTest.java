package org.lareferencia.core.worker.indexing;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocumentList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.domain.IndexingResult;
import org.lareferencia.core.domain.SnapshotIndexStatus;
import org.lareferencia.core.metadata.*;
import org.lareferencia.core.repository.validation.ValidationDatabaseManager;
import org.lareferencia.core.repository.validation.ValidationRecord;
import org.lareferencia.core.service.management.SnapshotIndexingService;
import org.lareferencia.core.service.management.SnapshotLogService;
import org.lareferencia.core.service.validation.ValidationManifestStore;
import org.lareferencia.core.service.validation.ValidatorFingerprint;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;

class FullRebuildReadFailureTest {
    @TempDir Path directory;
    private final ValidationDatabaseManager database = new ValidationDatabaseManager();
    private final HttpSolrClient solr = mock(HttpSolrClient.class);
    private final SnapshotIndexingService results = mock(SnapshotIndexingService.class);
    private IndexerWorker worker;
    private static final String DELETE_NETWORK = "<delete><query>network:UY</query></delete>";
    private static final String FIRST_PAGE = "<add><doc><field name=\"id\">first</field></doc></add>";

    @BeforeEach void setUp() throws Exception {
        Network network = new Network();
        network.setAcronym("UY");
        network.setMetadataStoreSchema("xoai");
        SnapshotMetadata metadata = new SnapshotMetadata();
        metadata.setNetwork(network);
        metadata.setSnapshotId(1L);
        ReflectionTestUtils.setField(database, "basePath", directory.toString());
        database.initializeSnapshot(metadata, List.of());

        worker = spy(new IndexerWorker("http://localhost:8983/solr/test"));
        worker.setExecuteIndexing(true);
        worker.setIncremental(false);
        worker.setPageSize(1);
        worker.setBeanName("frontend");
        worker.setTargetSchemaName("frontend");
        worker.setSolrNetworkIDField("network");
        worker.setRunningContext(new NetworkRunningContext(network, "index", null));
        ISnapshotStore store = mock(ISnapshotStore.class);
        when(store.findLastGoodKnownSnapshot(network)).thenReturn(1L);
        when(store.getSnapshotMetadata(1L)).thenReturn(metadata);
        var transformers = mock(MDFormatTransformerService.class);
        when(transformers.getMDTransformer("xoai", "frontend")).thenReturn(mock(IMDFormatTransformer.class));
        ReflectionTestUtils.setField(worker, "trfService", transformers);
        ReflectionTestUtils.setField(worker, "dbManager", database);
        ReflectionTestUtils.setField(worker, "snapshotStore", store);
        ReflectionTestUtils.setField(worker, "snapshotLogService", mock(SnapshotLogService.class));
        ReflectionTestUtils.setField(worker, "indexingResults", results);
        ReflectionTestUtils.setField(worker, "transactionManager", mock(PlatformTransactionManager.class));
        ReflectionTestUtils.setField(worker, "solrClient", solr);
    }

    private void sql(String statement) throws Exception {
        try (var connection = database.getDataSource(1L).getConnection(); var query = connection.createStatement()) {
            query.executeUpdate(statement);
        }
    }

    @AfterEach void close() { database.cleanup(); }

    @Test void validEmptyCatalogReplacesNetwork() throws Exception {
        var response = mock(QueryResponse.class);
        when(response.getResults()).thenReturn(new SolrDocumentList());
        when(solr.query(any(SolrQuery.class))).thenReturn(response);
        var calls = captureUpdates();
        worker.run();
        assertEquals(List.of(DELETE_NETWORK, "<commit/>"), calls);
        verify(results).record(eq(1L), eq(0L), eq("frontend"), argThat(r -> r.status() == SnapshotIndexStatus.INDEXED));
    }

    @ParameterizedTest
    @CsvSource({
        "INCREMENTAL, fingerprint, 10, UNKNOWN, UNKNOWN, parent snapshot 10 has status UNKNOWN",
        "INCREMENTAL, fingerprint, 10, FAILED, INDEXED, parent snapshot 10 has status FAILED",
        "INCREMENTAL, fingerprint, 10, INDEXED, FAILED, previous attempt",
        "INCREMENTAL, fingerprint,   , INDEXED, UNKNOWN, missing or invalid parent",
        "INCREMENTAL, fingerprint,  1, INDEXED, UNKNOWN, missing or invalid parent",
        "INCREMENTAL,            , 10, INDEXED, UNKNOWN, missing Solr record identity",
        "FULL,        fingerprint, 10, INDEXED, UNKNOWN, validation scope is FULL",
        "MISSING,     fingerprint, 10, INDEXED, UNKNOWN, unreadable validation manifest"
    })
    void unsafeDeltaRebuildsEvenUnchangedDocuments(String scope, String identity, Long parentId,
            SnapshotIndexStatus parentStatus, SnapshotIndexStatus currentStatus, String reason) throws Exception {
        prepareTwoPages();
        worker.setIncremental(true);
        worker.setSolrRecordIDValue(identity);
        var manifests = mock(ValidationManifestStore.class);
        var fingerprint = new ValidatorFingerprint(2, "SHA-256", "validation-pipeline-v2", "hash");
        fingerprint.setScope(scope);
        when(manifests.read(any())).thenReturn("MISSING".equals(scope) ? Optional.empty() : Optional.of(fingerprint));
        ReflectionTestUtils.setField(worker, "validationManifestStore", manifests);
        when(worker.snapshotStore.getPreviousSnapshotId(1L)).thenReturn(parentId);
        when(results.workerResult(10L, "frontend")).thenReturn(result(parentStatus));
        when(results.workerResult(1L, "frontend")).thenReturn(result(currentStatus));
        var calls = captureUpdates();
        var response = mock(QueryResponse.class);
        when(response.getResults()).thenReturn(new SolrDocumentList());
        when(solr.query(any(SolrQuery.class))).thenReturn(response);

        worker.run();

        verify(worker.snapshotLogService).addEntry(eq(1L), contains(reason));
        assertEquals(List.of(DELETE_NETWORK, FIRST_PAGE,
                "<add><doc><field name=\"id\">second</field></doc></add>", "<commit/>"), calls);
        verify(results).record(eq(1L), eq(0L), eq("frontend"), argThat(r -> r.status() == SnapshotIndexStatus.INDEXED));
    }

    private static IndexingResult result(SnapshotIndexStatus status) {
        return status == SnapshotIndexStatus.UNKNOWN ? null : new IndexingResult(status, "test", java.time.Instant.EPOCH, null);
    }

    @Test void rebuildSkipsTombstonesAndInvalidRecordsWithoutXml() throws Exception {
        sql("INSERT INTO record_validation(identifier_hash,identifier,is_valid,is_transformed,deleted) "
                + "VALUES ('a','tombstone',0,0,1), ('b','invalid',0,0,0)");
        var store = mock(IMetadataStore.class);
        ReflectionTestUtils.setField(worker, "metadataStore", store);
        var calls = captureUpdates();
        var response = mock(QueryResponse.class);
        when(response.getResults()).thenReturn(new SolrDocumentList());
        when(solr.query(any(SolrQuery.class))).thenReturn(response);
        worker.run();
        verifyNoInteractions(store);
        assertEquals(List.of(DELETE_NETWORK, "<commit/>"), calls);
    }

    @Test void unreadableEmptyCatalogPreservesNetwork() throws Exception {
        sql("ALTER TABLE record_validation RENAME COLUMN identifier_hash TO missing_hash");
        assertThrows(RuntimeException.class, worker::run);
        verifyFailureWithoutSolrUpdates();
    }

    @Test void unreadableFirstRowPreservesNetwork() throws Exception {
        prepareTwoPages();
        sql("UPDATE record_validation SET datestamp='invalid' WHERE identifier_hash='a'");
        assertThrows(RuntimeException.class, worker::run);
        verifyFailureWithoutSolrUpdates();
    }

    @Test void secondPageReadErrorMarksPartiallyWrittenRunAsFailed() throws Exception {
        prepareTwoPages();
        doAnswer(call -> {
            call.callRealMethod();
            sql("ALTER TABLE record_validation RENAME COLUMN identifier_hash TO missing_hash");
            return null;
        }).when(worker).postPage();
        var calls = captureUpdates();
        assertThrows(RuntimeException.class, worker::run);
        verify(worker).postPage();
        assertEquals(List.of(DELETE_NETWORK, FIRST_PAGE), calls);
        verifyFailedStatus();
    }

    @Test void completeCatalogPublishesBothPagesInOrderBeforeCommit() throws Exception {
        prepareTwoPages();
        var calls = captureUpdates();
        var response = mock(QueryResponse.class);
        when(response.getResults()).thenReturn(new SolrDocumentList());
        when(solr.query(any(SolrQuery.class))).thenReturn(response);
        worker.run();
        assertEquals(List.of(DELETE_NETWORK, FIRST_PAGE,
                "<add><doc><field name=\"id\">second</field></doc></add>", "<commit/>"), calls);
    }

    /** Inspect the XML requests in wire order without connecting to a running index. */
    private List<String> captureUpdates() throws Exception {
        var calls = new ArrayList<String>();
        when(solr.request(any(SolrRequest.class))).thenAnswer(call -> {
            SolrRequest<?> update = call.getArgument(0);
            var body = new ByteArrayOutputStream();
            update.getContentWriter("text/xml").write(body);
            calls.add(body.toString(StandardCharsets.UTF_8));
            return null;
        });
        return calls;
    }

    private void prepareTwoPages() throws Exception {
        sql("INSERT INTO record_validation(identifier_hash,identifier,is_valid,is_transformed,deleted) "
                + "VALUES ('a','first',1,0,0), ('b','second',1,0,0)");
        doAnswer(call -> {
            ((StringBuffer) ReflectionTestUtils.getField(worker, "stringBuffer")).append("<doc><field name=\"id\">")
                    .append(call.getArgument(0, ValidationRecord.class).getIdentifier())
                    .append("</field></doc>");
            return null;
        }).when(worker).processItem(any());
    }

    private void verifyFailureWithoutSolrUpdates() {
        verifyNoInteractions(solr);
        verifyFailedStatus();
    }

    private void verifyFailedStatus() {
        verify(results).record(eq(1L), eq(0L), eq("frontend"),
                argThat(r -> r.status() == SnapshotIndexStatus.FAILED && r.error() != null));
    }
}
