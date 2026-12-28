package org.lareferencia.core.worker.indexing;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.task.ApplicationActionPolicyException;
import org.lareferencia.core.task.WorkerConfigurationIntrospector;
import org.lareferencia.core.task.WorkerStep;
import org.lareferencia.core.worker.validation.RuleConfigurationException;
import org.springframework.context.ApplicationContext;

class SolrIndexProfileTest {
    @Test
    void expressionsMatchAnyOccurrenceAndRespectLegacyFilters() throws Exception {
        var metadata = new OAIRecordMetadata("test", """
                <metadata><element name="dc"><element name="type"><element name="driver">
                  <field name="value">article</field><field name="value">masterThesis</field>
                </element></element></element></metadata>
                """);
        var worker = new IndexerWorker("http://solr/solr/test");
        worker.setFilterExpression("dc.type.driver=%'.*Thesis' AND NOT dc.type.driver=='book'");
        assertTrue(worker.matchesFilters(metadata));
        worker.setContentFiltersByFieldName(Map.of("dc.type.driver", List.of("book")));
        assertFalse(worker.matchesFilters(metadata));
        worker.setFilterExpression("");
        assertFalse(worker.matchesFilters(metadata));
        worker.setContentFiltersByFieldName(null);
        assertTrue(worker.matchesFilters(metadata));
        assertThrows(RuleConfigurationException.class, () -> worker.setFilterExpression("dc.type.driver=%'['"));
    }

    @Test
    void bothOperationsRejectACollidingDestinationEvenIfSavedBeforeTheUpgrade() {
        var profile = new SolrIndexProfile();
        profile.setBeanName("publisher");
        profile.setResultKey("secondary");
        var worker = new IndexerWorker("http://SOLR:80/solr/biblio/");
        for (String operation : List.of("INDEX", "UNINDEX")) {
            var step = new WorkerStep(profile, operation);
            assertThrows(ApplicationActionPolicyException.class, () ->
                    worker.selectOperation(step, property -> Map.of("publisher", "http://solr/solr/biblio")));
        }
    }

    @Test
    void unrelatedWorkersDoNotExposeTheFilter() {
        var context = mock(ApplicationContext.class);
        when(context.getBean("other")).thenReturn(new IndexerWorker("http://solr/solr/oai"));
        var descriptor = new WorkerConfigurationIntrospector(context).describe("other", "other", null);
        assertFalse(descriptor.getProperties().stream().anyMatch(property -> "filterExpression".equals(property.getName())));
    }
}
