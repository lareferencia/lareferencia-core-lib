
/*
 *   Copyright (c) 2013-2022. LA Referencia / Red CLARA and others
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *   This file is part of LA Referencia software platform LRHarvester v4.x
 *   For any further information please contact Lautaro Matas <lmatas@gmail.com>
 */

package org.lareferencia.core.worker.indexing;

import java.util.HashSet;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.solr.client.solrj.SolrQuery;
import org.lareferencia.core.metadata.ISnapshotStore;
import org.lareferencia.core.service.management.SnapshotIndexingService;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.lareferencia.core.worker.solr.BaseSolrWorker;
import org.lareferencia.core.worker.solr.RunningSolrException;
import org.springframework.beans.factory.annotation.Autowired;

import lombok.Getter;
import lombok.Setter;

/**
 * Worker that removes all records from the Solr index for a specific network.
 * <p>
 * Used for full index cleanup operations.
 * </p>
 * 
 * @author LA Referencia Team
 */
public class FullUnindexerWorker extends BaseSolrWorker<NetworkRunningContext> {

    @Autowired private ISnapshotStore snapshotStore;
    @Autowired private SnapshotIndexingService indexingResults;

    // Frontend and semantic indexers can publish to the same Solr core.
    @Setter private Map<String, String> indexerUrls = Map.of();

    private static Logger logger = LogManager.getLogger(FullUnindexerWorker.class);

    @Getter
    @Setter
    private String solrNetworkIDField;

    @Getter
    @Setter
    private String solrRecordIDField = "id";

    /**
     * Creates a full unindexer worker with the specified Solr URL.
     * 
     * @param solrURL the Solr server URL
     */
    public FullUnindexerWorker(String solrURL) {
        super(solrURL);
    }

    /**
     * Executes the unindexing operation for the network.
     */
    private String networkQuery;
    private long documentsBefore;

    @Override
    public void execute() throws RunningSolrException {
        String acronym = runningContext.getNetwork().getAcronym();
        networkQuery = solrNetworkIDField + ":" + acronym;
        try {
            documentsBefore = countNetworkDocuments();
            logger.info("WORKER:{}: Unindex target={} query={} documentsBefore={}",
                    getName(), getSolrUrl(), networkQuery, documentsBefore);
            if (documentsBefore == 0) {
                logger.warn("No documents match {} in {}. Check this worker's Solr URL against the indexer and VuFind.",
                        networkQuery, getSolrUrl());
            }
            invalidateIndexers();
            deleteByField(solrNetworkIDField, acronym);
        } catch (Exception exception) {
            throw new RunningSolrException("Unindex failed: target=" + getSolrUrl()
                    + " query=" + networkQuery + " :: " + exception.getMessage());
        }
    }

    private void invalidateIndexers() {
        if (indexerUrls.isEmpty()) return; // Legacy profiles without incremental indexers.
        Long snapshotId = snapshotStore.findLastGoodKnownSnapshot(runningContext.getNetwork());
        if (snapshotId == null) return;
        var workers = new HashSet<String>();
        indexerUrls.forEach((worker, url) -> {
            if (getSolrUrl().equals(url.trim())) workers.add(worker);
        });
        // An installation override may point the delete worker at a different URL.
        if (workers.isEmpty()) workers.addAll(indexerUrls.keySet());
        indexingResults.invalidateForUnindex(snapshotId, snapshotStore.getPreviousSnapshotId(snapshotId), workers);
        logger.info("Invalidated Solr indexing results for snapshot {} and its parent: {}", snapshotId, workers);
    }

    @Override
    protected void postRun() throws RunningSolrException {
        try {
            solrCommit();
            long remaining = countNetworkDocuments();
            logger.info("WORKER:{}: Unindex committed target={} query={} documentsBefore={} documentsRemaining={}",
                    getName(), getSolrUrl(), networkQuery, documentsBefore, remaining);
            if (remaining > 0) {
                throw new RunningSolrException("Unindex verification failed: " + remaining
                        + " documents remain in " + getSolrUrl() + " for " + networkQuery
                        + ". Check concurrent indexing and the Solr query.");
            }
        } catch (RunningSolrException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new RunningSolrException("Unindex commit or verification failed: target=" + getSolrUrl()
                    + " query=" + networkQuery + " :: " + exception.getMessage());
        }
    }

    private long countNetworkDocuments() throws Exception {
        SolrQuery query = new SolrQuery(networkQuery);
        query.setRows(0);
        return solrClient.query(query).getResults().getNumFound();
    }

    @Override
    public String toString() {
        return "UnIndexer[Delete by " + this.solrNetworkIDField + "]";
    }

}
