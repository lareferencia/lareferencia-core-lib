package org.lareferencia.core.worker.indexing;

import java.util.HashSet;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.util.ClientUtils;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.metadata.ISnapshotStore;
import org.lareferencia.core.service.management.SnapshotIndexingService;
import org.lareferencia.core.worker.solr.RunningSolrException;

/** Explicit network removal only. A rebuild commits after publishing the replacement documents. */
record SolrNetworkDeletion(HttpSolrClient client, String networkField, Network network) {
    private static final Logger logger = LogManager.getLogger(SolrNetworkDeletion.class);

    private String query() {
        return networkField + ":" + ClientUtils.escapeQueryChars(network.getAcronym());
    }

    /** Invalidate first so a partial Solr failure cannot leave a trusted incremental base. */
    void delete(ISnapshotStore snapshots, SnapshotIndexingService results, Map<String, String> indexerUrls)
            throws RunningSolrException {
        try {
            long before = count();
            logger.info("Unindex target={} query={} documentsBefore={}", client.getBaseURL(), query(), before);
            if (before == 0) logger.warn("No documents match {} in {}", query(), client.getBaseURL());
            invalidateIndexers(snapshots, results, indexerUrls);
            client.deleteByQuery(query());
        } catch (Exception failure) {
            throw new RunningSolrException("Unindex failed: " + query() + " :: " + failure.getMessage());
        }
    }

    private void invalidateIndexers(ISnapshotStore snapshots, SnapshotIndexingService results,
            Map<String, String> indexerUrls) {
        if (indexerUrls.isEmpty()) {
            // Older XML has no link between deletion workers and publishers.
            logger.warn("No indexerUrls configured for {}. Run a full index before resuming incremental updates.", query());
            return;
        }
        Long snapshotId = snapshots.findLastGoodKnownSnapshot(network);
        if (snapshotId == null) return;
        var workers = new HashSet<String>();
        indexerUrls.forEach((worker, url) -> {
            if (client.getBaseURL().equals(url.trim().replaceFirst("/+$", ""))) workers.add(worker);
        });
        // A deployment may override the deletion URL independently of the XML defaults.
        if (workers.isEmpty()) workers.addAll(indexerUrls.keySet());
        results.invalidateForUnindex(snapshotId, snapshots.getPreviousSnapshotId(snapshotId), workers);
        logger.info("Invalidated Solr indexing results for snapshot {} and its parent: {}", snapshotId, workers);
    }

    /** A successful update alone does not prove that the deletion is visible. */
    void commitAndVerify() throws RunningSolrException {
        long remaining;
        try {
            client.commit();
            remaining = count();
        } catch (Exception failure) {
            throw new RunningSolrException("Unindex commit or verification failed: " + query() + " :: " + failure.getMessage());
        }
        logger.info("Unindex committed target={} query={} documentsRemaining={}", client.getBaseURL(), query(), remaining);
        if (remaining > 0) {
            throw new RunningSolrException("Unindex verification failed: " + remaining
                    + " documents remain in " + client.getBaseURL() + " for " + query());
        }
    }

    private long count() throws Exception {
        return client.query(new SolrQuery(query()).setRows(0)).getResults().getNumFound();
    }
}
