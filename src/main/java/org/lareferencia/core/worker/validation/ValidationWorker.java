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

package org.lareferencia.core.worker.validation;

import com.google.common.collect.Iterators;
import java.sql.SQLException;
import java.util.TreeMap;
import java.util.HexFormat;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.nio.file.Path;
import org.lareferencia.core.util.PathUtils;
import org.lareferencia.core.worker.validation.transformer.ImportEnrichments;
import org.springframework.beans.factory.annotation.Value;
import java.time.Clock;
import java.time.Year;
import org.lareferencia.core.worker.validation.validator.DynamicYearRangeFieldContentValidatorRule;
import org.lareferencia.core.worker.validation.transformer.FieldContentNormalizeRule;
import java.text.NumberFormat;
import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.List;
import java.util.ArrayList;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.repository.catalog.OAIRecord;
import org.lareferencia.core.repository.catalog.OAIRecordCatalogRepository;
import org.lareferencia.core.repository.jpa.NetworkRepository;
import org.lareferencia.core.service.management.SnapshotLogService;
import org.lareferencia.core.service.validation.ValidationService;
import org.lareferencia.core.service.validation.IValidationStatisticsService;
import org.lareferencia.core.service.validation.ValidationStatisticsException;
import org.lareferencia.core.service.validation.ValidationManifestStore;
import org.lareferencia.core.service.validation.ValidatorFingerprint;
import org.lareferencia.core.service.validation.ValidatorFingerprintService;
import org.lareferencia.core.repository.validation.ValidationDatabaseManager;
import org.lareferencia.core.repository.validation.RecordValidationRepository;
import org.lareferencia.core.metadata.IMetadataStore;
import org.lareferencia.core.metadata.ISnapshotStore;
import org.lareferencia.core.metadata.OAIRecordMetadata;
import org.lareferencia.core.metadata.OAIRecordMetadataParseException;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.lareferencia.core.worker.BaseIteratorWorker;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

/**
 * Worker that performs validation and transformation of harvested OAI records
 * using the SQLite catalog and validation store.
 * <p>
 * This is the NEW SQLite-based implementation that uses:
 * - {@link OAIRecordCatalogRepository} for OAI records (SQLite catalog)
 * - {@link ISnapshotStore} for snapshot metadata (SQL)
 * <p>
 * For the legacy SQL-based implementation, see {@link ValidationWorkerLegacy}.
 * <p>
 * This worker processes OAI records from SQLite catalog storage in a network
 * snapshot,
 * applying validation rules and metadata transformations. It supports both full
 * and
 * incremental validation modes.
 * <p>
 * The worker performs the following operations:
 * </p>
 * <ul>
 * <li>Reads OAI records from SQLite catalog (streaming)</li>
 * <li>Validates metadata records against configured validation rules</li>
 * <li>Applies primary and secondary transformations to valid records</li>
 * <li>Tracks validation statistics and observations</li>
 * <li>Writes validation results to the SQLite validation store</li>
 * </ul>
 * <p>
 * In incremental mode, changed active records are processed and deletions are applied. In full mode,
 * all non-deleted records are revalidated, allowing rule changes to be applied
 * retroactively.
 * </p>
 * 
 * @author LA Referencia Team
 * @see OAIRecord
 * @see IValidator
 * @see ITransformer
 * @see ValidationService
 */
@Component("validationWorkerFlowable")
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
public class ValidationWorker extends BaseIteratorWorker<OAIRecord, NetworkRunningContext> {

	private static Logger logger = LogManager.getLogger(ValidationWorker.class);

	NumberFormat percentajeFormat = NumberFormat.getPercentInstance();

	@Autowired
	NetworkRepository networkRepository;

	@Autowired
	private SnapshotLogService snapshotLogService;

	@Autowired
	private ISnapshotStore snapshotStore;

	@Autowired
	private IMetadataStore metadataStoreService;

	@Autowired
	protected OAIRecordCatalogRepository catalogRepository;

	private ITransformer transformer;
	private ITransformer secondaryTransformer;
	private IValidator validator;

	@Autowired
	private ValidationService validationManager;

	@Autowired
	IValidationStatisticsService validationStatisticsService;

	@Autowired
	private ValidatorFingerprintService validatorFingerprintService;

	@Autowired
	private ValidationManifestStore validationManifestStore;

	@Autowired
	private ValidationDatabaseManager validationDatabaseManager;

	@Autowired
	private RecordValidationRepository validationRecordRepository;

    private Clock clock = Clock.systemDefaultZone();
    private int referenceYear;
	private ValidatorFingerprint currentFingerprint;
	private java.util.stream.Stream<OAIRecord> catalogStream;
    private final List<BatchLookupRule> batchLookups = new ArrayList<>();

	// reusable objects
	private ValidatorResult reusableValidationResult;
	private Boolean wasTransformed;

	private SnapshotMetadata snapshotMetadata;
	private boolean reusingValidationDatabase;

	/**
	 * Constructs a new validation worker.
	 */
	public ValidationWorker() {
		super();

	}

	@Override
	public void preRun() {

		// new reusable validation result
		reusableValidationResult = new ValidatorResult();

		// trata de conseguir la ultima cosecha válida o el revalida el lgk
		Long snapshotId = snapshotStore.findLastHarvestingSnapshot(runningContext.getNetwork());

		if (snapshotId != null) {

			// Cargar metadata completo del snapshot y asignarlo al campo del padre
			this.snapshotMetadata = snapshotStore.getSnapshotMetadata(snapshotId);

            snapshotStore.startValidation(snapshotId);
            snapshotStore.resetSnapshotValidationCounts(snapshotId);
            try { validationManifestStore.invalidate(snapshotMetadata); }
            catch (Exception e) { throw new IllegalStateException("Cannot invalidate previous validation manifest", e); }
            referenceYear = Year.now(clock).getValue();
            try {
				if (runningContext.getNetwork().getTransformer() != null) {
					transformer = validationManager
							.createTransformerFromModel(runningContext.getNetwork().getTransformer());
				}

				if (runningContext.getNetwork().getSecondaryTransformer() != null) {
					secondaryTransformer = validationManager
							.createTransformerFromModel(runningContext.getNetwork().getSecondaryTransformer());
				}

                prepareRules(transformer);
                prepareRules(secondaryTransformer);
            } catch (Exception e) {
                throw new IllegalStateException("Cannot initialize transformers for " + snapshotMetadata.getNetwork().getAcronym() + ": " + e.getMessage(), e);
            }
            currentFingerprint = computeValidatorFingerprint();
            reusingValidationDatabase = tryReuseParentValidation(currentFingerprint);

            if (!reusingValidationDatabase) {
                try { validationStatisticsService.deleteValidationStatsObservationsBySnapshotID(snapshotId); }
                catch (ValidationStatisticsException e) { throw new IllegalStateException(e); }
                validationStatisticsService.initializeValidationForSnapshot(snapshotMetadata);
            } else {
                validationStatisticsService.initializeValidationForSnapshotReusingDatabase(snapshotMetadata);
            }


			try {
				// Abrir catálogo SQLite para lectura (fue creado durante harvesting)
				catalogRepository.openSnapshotForRead(snapshotMetadata);

                int recordsToValidate;
                if (reusingValidationDatabase) {
                    // Counting all changes can use the existing covering index.
                    recordsToValidate = Math.toIntExact(catalogRepository.countChanged(snapshotId));
                    // Apply tombstones before active records without materializing the delta.
                    try (var deleted = catalogRepository.streamChangedDeleted(snapshotMetadata)) {
                        var rows = deleted.iterator();
                        while (rows.hasNext()) {
                            if (isCancellationRequested()) return;
                            var record = rows.next();
                            validationRecordRepository.markDeletedRecord(snapshotId, record.getId(),
                                    record.getIdentifier(), record.getDatestamp());
                            recordsToValidate--;
                        }
                    }
                    catalogStream = recordsToValidate == 0 ? java.util.stream.Stream.empty()
                            : catalogRepository.streamChangedActive(snapshotMetadata);
                    logInfo("Reusing parent validation: validating " + recordsToValidate + " changed active records");
                } else {
                    recordsToValidate = Math.toIntExact(catalogRepository.countNotDeleted(snapshotId));
                    catalogStream = catalogRepository.streamNotDeleted(snapshotMetadata);
                }
                setIterator(withBatchLookups(catalogStream.iterator()), recordsToValidate);
			} catch (Exception e) {
				recordExecutionFailure(e);
				logError("Error initializing OAIRecord iterator for snapshot " + snapshotId + ": " + e.getMessage());
				this.stop();
				return;
			}

			boolean detailedDiagnose = runningContext.getBooleanActionOption(
					"DETAILED_DIAGNOSE", "DETAILED_DIAGNOSE", false);
			logger.debug("Detailed diagnose: " + detailedDiagnose);
			validationStatisticsService.setDetailedDiagnose(detailedDiagnose);

			try {

				if (runningContext.getNetwork().getValidator() != null) {
					validator = validationManager.createValidatorFromModel(runningContext.getNetwork().getValidator());
                    for (IValidatorRule rule : validator.getRules()) {
                        pinYear(rule);
                        var definition = snapshotMetadata.getRuleDefinition(rule.getRuleId());
                        if (definition != null) {
                            definition.setOccurrenceCaptureEnabled(detailedDiagnose && rule.isStoreOccurrences());
                        }
                    }
				} else {
					logInfo("No Validator was found for " + runningContext.toString() + "!!!");
				}

                pinNestedYears(transformer);
                pinNestedYears(secondaryTransformer);
				if (transformer == null && secondaryTransformer == null)
					logInfo("No transformers for " + runningContext.toString() + "!!!");

			} catch (ValidationException e) {
				recordExecutionFailure(e);
				logError(runningContext.toString() + ": " + e.getMessage());
				this.stop();
				return;
			}

		} else {
			logger.error("There is not a suitable snapshot for validation");
			recordExecutionFailure("There is not a suitable snapshot for validation");
			this.stop();
			return;
		}

		logInfo("Starting Validation/Transformation of " + runningContext.toString());

	}

    @Value("${store.basepath:/tmp/data/}")
    private String enrichmentBase;
    private final java.util.Map<String, SQLiteEnrichmentEdition> editions = new TreeMap<>();

    private void prepareRules(ITransformer chain) throws Exception {
        if (chain == null) return;
        for (var rule : chain.getRules()) {
            if (rule instanceof BatchLookupRule lookup) batchLookups.add(lookup);
            if (rule instanceof ImportEnrichments enrichment) {
                enrichment.validateConfiguration();
                String name = enrichment.getFilename();
                if (!editions.containsKey(name)) {
                    String network = snapshotMetadata.getNetwork().getAcronym();
                    var path = Path.of(enrichmentBase,
                            PathUtils.sanitizeNetworkAcronym(network), "enrichments", name);
                    var edition = new SQLiteEnrichmentEdition(path, network);
                    editions.put(name, edition);
                    if ("absent".equals(edition.digest())) {
                        String message = "Missing enrichment edition " + path;
                        logger.warn(message);
                        snapshotLogService.addEntry(snapshotMetadata.getSnapshotId(), "WARN: " + message);
                    }
                }
                enrichment.bind(editions.get(name));
            }
        }
    }

    private void pinYear(IValidatorRule rule) {
        if (rule instanceof DynamicYearRangeFieldContentValidatorRule annual) {
            annual.useReferenceYear(referenceYear);
        }
    }

    private void pinNestedYears(ITransformer chain) {
        if (chain == null) return;
        for (var rule : chain.getRules()) {
            if (rule instanceof FieldContentNormalizeRule normalize) {
                pinYear(normalize.getValidationRule());
            }
        }
    }

	/** Computes provenance; the completion manifest is published only after finalization. */
	private ValidatorFingerprint computeValidatorFingerprint() {
		try {
			ValidatorFingerprint fingerprint = validatorFingerprintService
					.fingerprintNetwork(runningContext.getNetwork(), runningContext.getBooleanActionOption(
                            "DETAILED_DIAGNOSE", "DETAILED_DIAGNOSE", false), referenceYear);

            if (!editions.isEmpty()) {
                var digest = MessageDigest.getInstance("SHA-256");
                digest.update(fingerprint.getHash().getBytes(StandardCharsets.UTF_8));
                digest.update("enrichment-catalog-id-v1".getBytes(StandardCharsets.UTF_8));
                for (var edition : editions.values()) {
                    digest.update(edition.digest().getBytes(StandardCharsets.UTF_8));
                }
                fingerprint.setHash(HexFormat.of().formatHex(digest.digest()));
            }
			logger.info("Computed validation pipeline fingerprint {} for snapshot {}",
					fingerprint.getHash(), snapshotMetadata.getSnapshotId());
			return fingerprint;
		} catch (Exception e) {
			logger.warn("Cannot compute validation pipeline fingerprint for snapshot {}. "
					+ "Validation will continue without this optional provenance data.",
					snapshotMetadata.getSnapshotId(), e);
			return null;
		}
	}

	private boolean tryReuseParentValidation(ValidatorFingerprint currentFingerprint) {
		if (!isIncremental() || currentFingerprint == null) return false;
		Long parentId = snapshotStore.getPreviousSnapshotId(snapshotMetadata.getSnapshotId());
		if (parentId == null || parentId.equals(snapshotMetadata.getSnapshotId())
                || snapshotStore.getSnapshotStatus(parentId) != org.lareferencia.core.domain.SnapshotStatus.VALID) return false;
		try {
			SnapshotMetadata parent = snapshotStore.getSnapshotMetadata(parentId);
			if (parent == null) return false;
			ValidatorFingerprint parentFingerprint = validationManifestStore.read(parent).orElse(null);
			if (parentFingerprint == null || !("FULL".equals(parentFingerprint.getScope()) || "INCREMENTAL".equals(parentFingerprint.getScope()))
					|| !currentFingerprint.getHash().equals(parentFingerprint.getHash())) return false;
			if (!catalogRepository.supportsChanges(snapshotMetadata)) return false;
			validationDatabaseManager.copySnapshotDatabase(parent, snapshotMetadata);
			return true;
		} catch (Exception e) {
			logger.warn("Cannot reuse validation from parent snapshot {}. Falling back to full validation.", parentId, e);
			return false;
		}
	}

    private Iterator<OAIRecord> withBatchLookups(Iterator<OAIRecord> source) {
        if (batchLookups.isEmpty()) return source;
        var batches = Iterators.partition(source, getPageSize());
        return Iterators.concat(Iterators.transform(batches, batch -> {
            var ids = batch.stream().map(OAIRecord::getIdentifier).toList();
            for (var lookup : batchLookups) lookup.prepareBatch(snapshotMetadata, ids);
            return batch.iterator();
        }));
    }

    @Override
    public void prePage() {}

    @Override
    public void postPage() {}

	@Override
	public void processItem(OAIRecord record) {

		try {
			// reset validation result
			reusableValidationResult.reset();

			logger.debug("Validating record: " + record.getId() + " :: " + record.getIdentifier());
			logger.debug("Initial status: " + record.getId() + " :: " + record.getIdentifier() + "::");
			wasTransformed = false;

			// carga la metadata original sin transformar
			logger.debug("Load metadata: " + record.getId() + " :: " + record.getIdentifier());
			String metadataStr = metadataStoreService.getMetadata(snapshotMetadata, record.getOriginalMetadataHash());
			OAIRecordMetadata metadata = new OAIRecordMetadata(record.getIdentifier(), metadataStr);

			// si corresponde lo transforma

			logger.debug("Starting transformations: " + record.getId() + " :: " + record.getIdentifier());

			// transforma

			if (transformer != null) {
				logger.debug("Primary transformer: " + record.getId() + " :: " + record.getIdentifier());
				wasTransformed |= transformer.transform(this.snapshotMetadata, record, metadata);
			}

			if (secondaryTransformer != null) {
				logger.debug("Secondary transformer: " + record.getId() + " :: " + record.getIdentifier());
				wasTransformed |= secondaryTransformer.transform(this.snapshotMetadata, record, metadata);
			}

			logger.debug(record.getId() + " :: " + record.getIdentifier() + "  Transformed: " + wasTransformed);

			// if validator is defined
			if (validator != null) {

				logger.debug("Validating: " + record.getId() + " :: " + record.getIdentifier());

				// validación
				reusableValidationResult = validator.validate(metadata, reusableValidationResult);
			} else { // if no validator is set, then record is consired valid and the validation
						// results are set to true

				reusableValidationResult.setValid(true);
			}

			logger.debug(record.getId() + " :: " + record.getIdentifier() + " final status: ");

			reusableValidationResult.setTransformed(wasTransformed);

            // store metadata if needed and set publishedMetadataHash
			String publishedMetadataHash = record.getOriginalMetadataHash();

			// if transformed store the metadata, get hash and set datestamp as now
			if (wasTransformed) {
				publishedMetadataHash = metadataStoreService.storeAndReturnHash(snapshotMetadata, metadata.toString());
				record.setDatestamp(LocalDateTime.now(java.time.ZoneOffset.UTC));
			}
			// store publishedMetadataHash in validation result
			reusableValidationResult.setMetadataHash(publishedMetadataHash);

			// Se almacenan las estadísticas de cosecha
			logger.debug("Storing diagnose " + record.getId() + " :: " + record.getIdentifier());
			// validationStatsObservations.add(
			// validationStatisticsService.buildObservation(record,
			// reusableValidationResult) );
			validationStatisticsService.addObservation(snapshotMetadata, record, reusableValidationResult);

		} catch (OAIRecordMetadataParseException e) {

			recordExecutionFailure(e);
			logError("Metadata parsing record ID: " + record.getId() + " oai_id: " + record.getIdentifier() + " :: "
					+ e.getMessage());
			// logger.debug( record.getOriginalXML());
			snapshotStore.markValidationFailed(snapshotMetadata.getSnapshotId());
			this.stop();

		} catch (ValidationException e) {
			recordExecutionFailure(e);
			logError("Validation error:" + runningContext.toString() + ": " + e.getMessage());
			snapshotStore.markValidationFailed(snapshotMetadata.getSnapshotId());
			this.stop();

		} catch (Exception e) {
			recordExecutionFailure(e);
			logError("Unknown validation error:" + runningContext.toString() + ": " + e.getMessage());
			snapshotStore.markValidationFailed(snapshotMetadata.getSnapshotId());
			this.stop();
		}

	}

    @Override
    public void run() {
        try { super.run(); }
        catch (RuntimeException e) {
            recordExecutionFailure(e);
            if (snapshotMetadata != null) snapshotStore.markValidationFailed(snapshotMetadata.getSnapshotId());
            throw e;
        } finally {
            for (var edition : editions.values()) {
                try { edition.close(); } catch (SQLException e) { logger.warn("Closing enrichment edition", e); }
            }
            editions.clear();
            batchLookups.forEach(BatchLookupRule::clearBatch);
            batchLookups.clear();
            if (catalogStream != null) catalogStream.close();
            if (snapshotMetadata != null) {
                catalogRepository.closeSnapshot(snapshotMetadata.getSnapshotId());
                validationDatabaseManager.closeDataSource(snapshotMetadata.getSnapshotId());
            }
        }
    }

    @Override
    protected void onCancelled() {
        if (snapshotMetadata == null) return;
        // Partial results are never published as a completed validation.
        validationStatisticsService.flushPendingProgress(snapshotMetadata.getSnapshotId());
        if (getExecutionFailure() != null) snapshotStore.markValidationFailed(snapshotMetadata.getSnapshotId());
        else snapshotStore.markValidationStopped(snapshotMetadata.getSnapshotId());
        logInfo("Validation/Transformation interrupted before completion");
    }

    @Override
    public void postRun() {
        Long snapshotId = snapshotMetadata.getSnapshotId();
        validationStatisticsService.finalizeValidationForSnapshot(snapshotId);
        if (isCancellationRequested()) return;
        if (currentFingerprint != null) {
            currentFingerprint.setScope(reusingValidationDatabase ? "INCREMENTAL" : "FULL");
            try { validationManifestStore.write(snapshotMetadata, currentFingerprint); }
            catch (java.io.IOException e) { throw new IllegalStateException(e); }
        }
        snapshotStore.finishValidation(snapshotId);
        logInfo("Finishing Validation/Transformation of " + runningContext.toString());
    }

	@Override
	public String toString() {
		return "Transform/Validate(" + percentajeFormat.format(this.getCompletionRate()) + ")"
				+ (isIncremental() ? "(I)" : "(F)");
	}

	private void logError(String message) {
		logger.error(message);
		snapshotLogService.addEntry(snapshotMetadata.getSnapshotId(), "ERROR: " + message);
	}

	private void logInfo(String message) {
		logger.info(message);
		snapshotLogService.addEntry(snapshotMetadata.getSnapshotId(), "INFO: " + message);
	}

}
