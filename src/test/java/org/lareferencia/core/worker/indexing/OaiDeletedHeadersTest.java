package org.lareferencia.core.worker.indexing;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.request.DirectXmlRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.util.NamedList;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.repository.validation.ValidationRecord;
import org.lareferencia.core.util.IRecordFingerprintHelper;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

class OaiDeletedHeadersTest {
    private final HttpSolrClient solr = mock(HttpSolrClient.class);

    @Test
    void replacesOnlyMatchingPublicRecordsWithoutReadingMetadata() throws Exception {
        var worker = provider();
        var deleted = new ValidationRecord("one", "oai:uy:1", null, false, false, null, Map.of());
        deleted.setDeleted(true);
        var invalid = new ValidationRecord("two", "oai:uy:2", null, false, false, null, Map.of());
        var previous = new SolrDocument();
        previous.setField("item.id", 42L);
        previous.setField("item.handle", "oai:uy:1");
        previous.setField("item.collections", List.of("UY", "books"));
        previous.setField("item.communities", List.of("university"));
        previous.setField("item.compile", "private content");
        var matches = new SolrDocumentList();
        matches.add(previous);
        matches.setNumFound(1);
        respondWith(matches);

        worker.prePage();
        worker.processItem(deleted);
        worker.processItem(invalid);
        verifyNoInteractions(solr);
        worker.flushPage();
        worker.flushPage();

        var query = ArgumentCaptor.forClass(SolrQuery.class);
        verify(solr).query(query.capture(), eq(SolrRequest.METHOD.POST));
        assertEquals(2, query.getValue().getRows());
        assertArrayEquals(new String[]{"item.collections:\"UY\"", "item.public:true", "-item.deleted:true"},
                query.getValue().getFilterQueries());
        assertFalse(query.getValue().getFields().contains("item.compile"));
        var update = ArgumentCaptor.forClass(DirectXmlRequest.class);
        verify(solr).request(update.capture());
        var bytes = new ByteArrayOutputStream();
        update.getValue().getContentWriter(null).write(bytes);
        String xml = bytes.toString(StandardCharsets.UTF_8);
        for (String value : List.of("42", "oai:uy:1", "UY", "books", "university")) {
            assertTrue(xml.contains(">" + value + "</field>"), xml);
        }
        assertTrue(xml.contains("name=\"item.deleted\">true"));
        assertTrue(xml.contains("name=\"item.public\">true"));
        assertTrue(xml.contains("item.lastmodified"));
        assertFalse(xml.contains("oai:uy:2"));
        assertFalse(xml.contains("item.compile"));
        verifyNoMoreInteractions(solr);
    }

    @Test
    void skipsFullRebuildsAndDoesNotInventHeadersForMissingOrAlreadyDeletedRecords() throws Exception {
        var worker = provider();
        var invalid = new ValidationRecord("one", "urn:one", null, false, false, null, Map.of());
        ReflectionTestUtils.setField(worker, "useIncrementalDelta", false);
        worker.prePage();
        worker.processItem(invalid);
        worker.flushPage();
        verifyNoInteractions(solr);
        respondWith(new SolrDocumentList());
        ReflectionTestUtils.setField(worker, "useIncrementalDelta", true);
        worker.prePage();
        worker.processItem(invalid);
        worker.flushPage();
        verify(solr).query(any(SolrQuery.class), eq(SolrRequest.METHOD.POST));
        verifyNoMoreInteractions(solr);
    }

    @Test
    void failsInsteadOfPublishingAnIncompleteLookup() throws Exception {
        var incomplete = new SolrDocumentList();
        incomplete.setNumFound(1);
        respondWith(incomplete);
        assertThrows(IOException.class, () ->
                OaiDeletedHeaders.appendTo(new StringBuffer(), solr, "UY", Set.of("oai:uy:1")));
    }

    @Test
    void rejectsOmittedResultsEvenWhenSolrReportsZeroMatches() throws Exception {
        QueryResponse response = respondWith(new SolrDocumentList());
        NamedList<Object> header = new NamedList<>();
        header.add("partialResults", "omitted");
        doReturn(header).when(response).getResponseHeader();
        assertThrows(IOException.class, () ->
                OaiDeletedHeaders.appendTo(new StringBuffer(), solr, "UY", Set.of("oai:uy:1")));
    }

    @Test
    void keepsPhysicalDeletionWhenDisabled() throws Exception {
        var worker = provider();
        worker.setIndexDeletedRecords(false);
        ReflectionTestUtils.setField(worker, "recordFingerprintHelper", mock(IRecordFingerprintHelper.class, CALLS_REAL_METHODS));
        worker.prePage();
        worker.processItem(new ValidationRecord("one", "handle", null, false, false, null, Map.of()));
        worker.flushPage();
        verify(solr).deleteByQuery("item.handle:handle");
        verifyNoMoreInteractions(solr);
    }

    private QueryResponse respondWith(SolrDocumentList documents) throws Exception {
        var response = mock(QueryResponse.class);
        when(response.getResults()).thenReturn(documents);
        when(solr.query(any(SolrQuery.class), eq(SolrRequest.METHOD.POST))).thenReturn(response);
        return response;
    }

    private IndexerWorker provider() throws Exception {
        var network = new Network();
        network.setAcronym("UY");
        var worker = new IndexerWorker("http://localhost:8983/solr/test");
        worker.solrClient.close();
        worker.solrClient = solr;
        worker.setRunningContext(new NetworkRunningContext(network));
        worker.setTargetSchemaName("provider");
        worker.setSolrRecordIDField("item.handle");
        worker.setSolrNetworkIDField("item.collections");
        worker.setSolrRecordIDValue("identifier");
        worker.setIndexDeletedRecords(true);
        ReflectionTestUtils.setField(worker, "useIncrementalDelta", true);
        return worker;
    }
}
