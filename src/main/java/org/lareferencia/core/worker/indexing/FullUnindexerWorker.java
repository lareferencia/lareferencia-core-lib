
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

import java.util.Map;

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

    private SolrNetworkDeletion deletion;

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

    @Override
    public void execute() throws RunningSolrException {
        deletion = new SolrNetworkDeletion(solrClient, solrNetworkIDField, runningContext.getNetwork());
        deletion.delete(snapshotStore, indexingResults, indexerUrls);
    }

    @Override
    protected void postRun() throws RunningSolrException {
        deletion.commitAndVerify();
    }

    @Override
    public String toString() {
        return "UnIndexer[Delete by " + this.solrNetworkIDField + "]";
    }

}
