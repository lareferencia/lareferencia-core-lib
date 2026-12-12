package org.lareferencia.core.worker.indexing;

import java.util.List;
import java.util.Map;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.metadata.IMetadataStore;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.repository.validation.ValidationRecord;
import org.lareferencia.core.util.IRecordFingerprintHelper;
import org.springframework.test.util.ReflectionTestUtils;

import static org.mockito.Mockito.*;

class IncrementalContentFilterTest {
    @Test
    void bothIndexersRemoveTheExistingDocumentWhenTheNewMetadataFailsTheFilter() throws Exception {
        var bibliographic = new IndexerWorker("http://localhost:8983/solr/test");
        bibliographic.solrClient.close();
        for (BaseIndexerWorker worker : List.of(bibliographic, new SemanticIndexerWorker())) {
            var solr = mock(HttpSolrClient.class);
            var store = mock(IMetadataStore.class);
            var snapshot = new SnapshotMetadata();
            var record = new ValidationRecord("hash", "record-42", null, true, false, "updated", Map.of());
            when(store.getMetadata(snapshot, "updated")).thenReturn("""
                    <metadata xmlns="http://www.lyncode.com/xoai"><element name="dc">
                      <element name="type"><field name="value">book</field></element>
                    </element></metadata>
                    """);
            ReflectionTestUtils.setField(worker, "solrClient", solr);
            ReflectionTestUtils.setField(worker, "metadataStore", store);
            ReflectionTestUtils.setField(worker, "snapshotMetadata", snapshot);
            ReflectionTestUtils.setField(worker, "recordFingerprintHelper", mock(IRecordFingerprintHelper.class, CALLS_REAL_METHODS));
            ReflectionTestUtils.setField(worker, "solrRecordIDValue", "identifier");
            ReflectionTestUtils.setField(worker, "contentFiltersByFieldName", Map.of("dc.type", List.of("article")));
            ReflectionTestUtils.setField(worker, "useIncrementalDelta", true);
            worker.processItem(record);
            verify(solr).deleteByQuery("id:record\\-42");
            verifyNoMoreInteractions(solr);
        }
    }
}
