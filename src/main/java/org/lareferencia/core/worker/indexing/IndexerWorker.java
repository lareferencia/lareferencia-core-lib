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

import java.io.IOException;
import java.text.NumberFormat;
import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.HttpSolrClient;
import org.apache.solr.client.solrj.request.DirectXmlRequest;
import org.apache.solr.client.solrj.util.ClientUtils;
import org.lareferencia.core.domain.OAIRecord;
import org.lareferencia.core.repository.validation.ValidationRecord;
import org.lareferencia.core.repository.validation.ValidationRecordPaginator;
import org.lareferencia.core.repository.validation.ValidationDatabaseManager;
import org.lareferencia.core.metadata.IMDFormatTransformer;
import org.lareferencia.core.metadata.IMetadataStore;
import org.lareferencia.core.metadata.MDFormatTranformationException;
import org.lareferencia.core.metadata.MDFormatTransformerService;
import org.lareferencia.core.metadata.MDTransformerParameterSetter;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadataParseException;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.task.OperationAwareWorker;
import org.lareferencia.core.task.WorkerStep;
import org.lareferencia.core.util.date.DateHelper;
import org.lareferencia.core.worker.validation.validator.FieldExpressionEvaluator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import lombok.Getter;
import lombok.Setter;

/**
 * Worker that indexes harvested records into Solr.
 * <p>
 * Transforms and indexes validated records with optional deletion support.
 * </p>
 * 
 * @author LA Referencia Team
 */
@Component("indexerWorkerFlowable")
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
public class IndexerWorker extends BaseIndexerWorker implements OperationAwareWorker {

	@Autowired
	private IMetadataStore metadataStore;

	@Autowired
	private ValidationDatabaseManager dbManager;

	private static Logger logger = LogManager.getLogger(IndexerWorker.class);

	@Autowired
	MDFormatTransformerService trfService;

	private IMDFormatTransformer metadataTransformer;

	protected HttpSolrClient solrClient;

	@Getter
	private String solrUrl;

	private Long snapshotId;
	private SnapshotMetadata snapshotMetadata;
	private boolean useIncrementalDelta;

	@Getter
	@Setter
	private String targetSchemaName;

	@Getter
	@Setter
	private String solrNetworkIDField;

	@Getter
	@Setter
	private String solrRecordIDField = "id";
	@Getter @Setter
	private String solrRecordIDValue;

	@Getter
	@Setter
	private boolean executeDeletion = false;

	@Getter
	@Setter
	private boolean executeIndexing = false;

	@Getter
	@Setter
	private boolean indexDeletedRecords = false;

	@Getter
	@Setter
	private boolean indexNetworkAttributes = false;

	@Getter
	@Setter
	private Map<String, List<String>> contentFiltersByFieldName = null;

	@Getter
	private String filterExpression = "";
	private Predicate<OAIRecordMetadata> filter = metadata -> true;

	/** Only expose this setting on profiles that declare it, never on unrelated OAI workers. */
	@java.beans.Transient
	public void setFilterExpression(String expression) {
		filterExpression = expression == null ? "" : expression.strip();
		filter = filterExpression.isEmpty() ? metadata -> true : FieldExpressionEvaluator.compileFilter(filterExpression);
	}

	private StringBuffer stringBuffer;
	private final Set<String> withdrawnHandles = new LinkedHashSet<>();

	NumberFormat percentajeFormat = NumberFormat.getPercentInstance();

	/**
	 * Creates an indexer worker with the specified Solr URL.
	 * 
	 * @param solrURL the Solr server URL
	 */
	public IndexerWorker(String solrURL) {
		super();
		setSolrUrl(solrURL);
	}

	@Override
	public void selectOperation(WorkerStep step, Function<String, Map<String, String>> valuesByProfile) {
		String key = step.configuration().resultKey();
		if (!key.equals(step.beanName())) {
			// Check the effective URL again for installations upgraded with overlapping defaults.
			SolrIndexProfile.requireSeparateCollection(key, solrUrl, valuesByProfile.apply("solrUrl"));
		}
		useIndexProfile(key, configurationHash());
		selectOperation(step.operation(), valuesByProfile);
	}

	/** Only changes affecting the destination or output require replaying unchanged records. */
	private String configurationHash() {
		return DigestUtils.sha256Hex(String.join("\u0000", solrUrl, targetSchemaName, solrNetworkIDField,
				solrRecordIDField, solrRecordIDValue, Boolean.toString(indexDeletedRecords),
				Boolean.toString(indexNetworkAttributes), filterExpression));
	}

	@Override
	public void selectOperation(String operation, Function<String, Map<String, String>> valuesByBean) {
		switch (operation) {
			case "INDEX" -> {
				executeIndexing = true;
				executeDeletion = true; // Full rebuilds replace the previous documents.
			}
			case "UNINDEX" -> {
				executeIndexing = false;
				executeDeletion = true;
				resolveIndexerUrls(solrUrl, valuesByBean.apply("solrUrl"));
			}
			default -> throw new IllegalArgumentException("Unknown indexing operation: " + operation);
		}
	}

	/** Rebuilds the Solr client when the installation-level worker configuration changes. */
	public synchronized void setSolrUrl(String solrUrl) {
		if (solrUrl == null || solrUrl.isBlank()) throw new IllegalArgumentException("Solr URL must not be blank");
		HttpSolrClient replacement = new HttpSolrClient.Builder(solrUrl.trim()).build();
		HttpSolrClient previous = this.solrClient;
		this.solrClient = replacement;
		this.solrUrl = solrUrl.trim();
		if (previous != null) try { previous.close(); } catch (java.io.IOException exception) { logger.warn("Could not close previous Solr client", exception); }
	}

	/**
	 * Initializes the indexer before processing starts.
	 */
	public void preRun() {
		// Empty incremental runs never call prePage; reset state for every execution.
		stringBuffer = new StringBuffer();
		withdrawnHandles.clear();

		if (executeDeletion && !executeIndexing) {
			unindexNetwork(solrClient, solrNetworkIDField);
		} else {

			// busca el lgk
			snapshotId = snapshotStore.findLastGoodKnownSnapshot(runningContext.getNetwork()); // snpshotRepository.findLastGoodKnowByNetworkID(runningContext.getNetwork().getId());

			if (snapshotId != null) { // solo si existe un lgk
				if (executeIndexing) beginIndexing(snapshotId);

				snapshotMetadata = snapshotStore.getSnapshotMetadata(snapshotId);
				useIncrementalDelta = useDelta(snapshotMetadata, solrRecordIDValue);

				prepareIndex();

				String mode = useIncrementalDelta ? "Incremental indexing" : "Full indexing";
				logger.debug(mode + " (" + this.targetSchemaName + "): " + snapshotId);
				logInfo(mode + ": " + runningContext.toString() + "(" + this.targetSchemaName + ")");

				// establece el transformador para indexación
				try {
					// Create paginator for validation records
					ValidationRecordPaginator paginator = new ValidationRecordPaginator(
							snapshotMetadata, dbManager, useIncrementalDelta);
					paginator.setPageSize(getPageSize());
					this.setPaginator(paginator);

					metadataTransformer = trfService
							.getMDTransformer(runningContext.getNetwork().getMetadataStoreSchema(), targetSchemaName);

					metadataTransformer.setParameter("networkAcronym", runningContext.getNetwork().getAcronym());
					metadataTransformer.setParameter("networkName", runningContext.getNetwork().getName());
					metadataTransformer.setParameter("institutionName",
							runningContext.getNetwork().getInstitutionName());
					metadataTransformer.setParameter("institutionAcronym",
							runningContext.getNetwork().getInstitutionAcronym());

					// Set parameters from network attributes
					if (indexNetworkAttributes)
						MDTransformerParameterSetter.setParametersFromMap(metadataTransformer, "attr_",
								runningContext.getNetwork().getAttributes());

					if (!useIncrementalDelta) {
						paginator.verifyReadable();
						if (isCancellationRequested()) return;
						logInfo("Replacing network documents for " + targetSchemaName);
						delete(runningContext.getNetwork().getAcronym());
					}
				} catch (MDFormatTranformationException e) {
					logError("Metadata transformation configuration ERROR at indexing: " + runningContext.toString()
							+ " " + runningContext.getNetwork().getMetadataStoreSchema() + " >> " + targetSchemaName
							+ " error: " + e.getMessage());
					error();
				}

			} else {

				logError("Didn't find LGKSnapshot on the network: " + runningContext.toString());
				error();
			}

		}
	}

	public void prePage() {
		stringBuffer = new StringBuffer();
		withdrawnHandles.clear();
	}

	public void processItem(ValidationRecord record) {

		try {
			// Full rebuilds already removed these documents. Tombstones may have no XML.
			if (record.isDeleted() || !record.isValid()) {
				if (useIncrementalDelta) removeIndexedRecord(record);
				return;
			}

			OAIRecordMetadata metadata = new OAIRecordMetadata(record.getIdentifier(),
					metadataStore.getMetadata(snapshotMetadata, record.getPublishedMetadataHash()));

			if (!matchesFilters(metadata)) {
				if (useIncrementalDelta) removeIndexedRecord(record);
				return;
			}

			metadataTransformer.setParameter("fingerprint", fingerprint(record));

			metadataTransformer.setParameter("identifier", record.getIdentifier());

			// Stable numeric ID derived from the textual record fingerprint.
			OAIRecord identityRecord = new OAIRecord();
			identityRecord.setIdentifier(record.getIdentifier());
			metadataTransformer.setParameter("record_id",
					recordFingerprintHelper.getRecordIdLong(identityRecord, snapshotMetadata).toString());

			// metadata como string
			if (record.getDatestamp() != null)
				metadataTransformer.setParameter("timestamp",
						DateHelper.getDateTimeMachineString(record.getDatestamp()));

			metadataTransformer.setParameter("deleted", "false");
			metadataTransformer.setParameter("metadata", metadata.toString());
			queueDocument(record, metadata, metadataTransformer);

		} catch (MDFormatTranformationException e) {

			logError("Index::RecordID:" + record.getIdentifierHash() + " oai_id:" + record.getIdentifier()
					+ " transformation Error xslt with the schema: " + targetSchemaName + " :: " + e.getMessage());
			logger.debug(e.getMessage(), e);
			// logger.debug("Record Metadata: \n" + metadata.toString() + "\n\n");
			error();
		} catch (OAIRecordMetadataParseException e) {
			logError("Index::RecordID:" + record.getIdentifierHash() + " oai_id:" + record.getIdentifier()
					+ " error getting record metadata: :: " + e.getMessage());
		} catch (Exception e) {
			// Catches MetadataRecordStoreException and other exceptions
			logError("Index::RecordID:" + record.getIdentifierHash() + " oai_id:" + record.getIdentifier()
					+ " error: :: " + e.getMessage());
		}

	}

	/** Legacy XML filters require one matching occurrence per field, in addition to the expression. */
	boolean matchesFilters(OAIRecordMetadata metadata) {
		if (!filter.test(metadata)) return false;
		if (contentFiltersByFieldName == null) return true;
		return contentFiltersByFieldName.entrySet().stream().allMatch(entry ->
				metadata.getFieldOcurrences(entry.getKey()).stream().anyMatch(entry.getValue()::contains));
	}

	/** Called after selecting the snapshot and before any Solr updates or deletions. */
	protected void prepareIndex() { }

	protected void queueDocument(ValidationRecord record, OAIRecordMetadata metadata,
			IMDFormatTransformer transformer) throws MDFormatTranformationException, IOException, SQLException {
		String xml = transformer.transformToString(metadata.getDOMDocument());
		stringBuffer.append(xml);
		logger.debug("Transformed record {} :: {}", record.getIdentifierHash(), xml);
	}

	protected void flushPage() throws IOException, SolrServerException {
		if (!withdrawnHandles.isEmpty()) {
			OaiDeletedHeaders.appendTo(stringBuffer, solrClient, runningContext.getNetwork().getAcronym(), withdrawnHandles);
			withdrawnHandles.clear();
		}
		if (stringBuffer != null && stringBuffer.length() > 0) {
			sendUpdateToSolr("<add>" + stringBuffer + "</add>");
			stringBuffer.setLength(0);
		}
	}

	public void postPage() {
		try {
			flushPage();
		} catch (Exception e) {
			logError("Error submitting Solr page for " + runningContext + ": " + e.getMessage());
			solrRollback();
			error();
		}
	}

	public void postRun() {

		try {
			// Paginator cleanup is handled by BaseBatchWorker

			postPage();
			if (isCancellationRequested()) return;

			this.sendUpdateToSolr("<commit/>");
			indexingCommitted();

			logInfo("Finishing Indexing: " + runningContext.toString() + "(" + this.targetSchemaName + ")");
			logInfo("Indexed documents in " + runningContext.getNetwork().getAcronym() + "::" + this.targetSchemaName
					+ " = " + this.queryForNetworkDocumentCount(runningContext.getNetwork().getAcronym()));

		} catch (SolrServerException | IOException | HttpSolrClient.RemoteSolrException e) {
			logError("Issues when commiting to SOLR: " + runningContext.toString() + ": " + e.getMessage());
			error();
		}
	}

	/******************* Auxiliares ********** */
	private void removeIndexedRecord(ValidationRecord record) throws IOException, SolrServerException {
		// Only the standard OAI provider has the stored fields needed for transient deletions.
		if (indexDeletedRecords && "provider".equals(targetSchemaName)
				&& "item.handle".equals(solrRecordIDField) && "identifier".equalsIgnoreCase(solrRecordIDValue)
				&& "item.collections".equals(solrNetworkIDField)) {
			withdrawnHandles.add(record.getIdentifier());
			return;
		}
		String value = deleteIdentity(record, snapshotMetadata, solrRecordIDValue);
		solrClient.deleteByQuery(solrRecordIDField + ":" + ClientUtils.escapeQueryChars(value));
	}

	private void error() {
		this.stop();
	}

	private void logError(String message) {
		recordExecutionFailure(message);
		logger.error(message);
		snapshotLogService.addEntry(snapshotId, "ERROR: " + message);
	}

	private void logInfo(String message) {
		logger.info(message);
		snapshotLogService.addEntry(snapshotId, "INFO: " + message);
	}

	private void delete(String networkAcronym) {
		// Borrado de la red
		try {
			this.sendUpdateToSolr(
					"<delete><query>" + this.solrNetworkIDField + ":" + networkAcronym + "</query></delete>");
		} catch (SolrServerException | IOException | HttpSolrClient.RemoteSolrException e) {
			logError("Issues when deleting index: " + runningContext.toString() + ": " + e.getMessage());
			error();
		}
	}

	private Long queryForNetworkDocumentCount(String networkAcronym) {

		try {
			return this.sendCountQueryToSolr(this.solrNetworkIDField + ":" + networkAcronym);

		} catch (Exception e) {
			logWarning("Issues when querying for network document count: " + runningContext.toString() + ": "
					+ e.getMessage());
		}
		return null;
	}

	private void solrRollback() {

		try {
			this.sendUpdateToSolr("<rollback/>");
		} catch (SolrServerException | IOException | HttpSolrClient.RemoteSolrException e) {
			logError("Issues with rollback  " + runningContext.toString() + ": " + e.getMessage());
			error();
		}
	}

	private void sendUpdateToSolr(String data)
			throws SolrServerException, IOException, HttpSolrClient.RemoteSolrException {
		DirectXmlRequest request = new DirectXmlRequest("/update", data);
		solrClient.request(request);
	}

	private Long sendCountQueryToSolr(String queryString) {
		try {
			// Create select query
			SolrQuery query = new SolrQuery();
			query.setQuery(queryString);
			query.setRows(0);

			return solrClient.query(query).getResults().getNumFound();

		} catch (SolrServerException | IOException | HttpSolrClient.RemoteSolrException e) {
			logWarning("Issues with query  " + runningContext.toString() + ": " + e.getMessage());
		}
		return null;
	}

	private void logWarning(String message) {
		logger.warn(message);
		snapshotLogService.addEntry(snapshotId, "WARN: " + message);
	}

	@Override
	public String toString() {
		return "Indexer[" + ((executeDeletion && !executeIndexing) ? "Delete:" : "") + targetSchemaName + "]("
				+ percentajeFormat.format(this.getCompletionRate()) + ")";
	}

}
