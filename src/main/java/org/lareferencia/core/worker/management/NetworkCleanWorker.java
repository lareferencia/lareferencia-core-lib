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

package org.lareferencia.core.worker.management;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.repository.jpa.NetworkRepository;
import org.lareferencia.core.service.validation.IValidationStatisticsService;
import org.lareferencia.core.service.validation.ValidationStatisticsException;
import org.lareferencia.core.metadata.ISnapshotStore;
import org.lareferencia.core.metadata.SnapshotRetention;
import org.lareferencia.core.worker.BaseWorker;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.springframework.beans.factory.annotation.Autowired;

import lombok.Getter;
import lombok.Setter;
import org.lareferencia.core.repository.catalog.OAIRecordCatalogRepository;

import java.util.List;

/**
 * Worker that cleans network snapshot data or deletes an entire network.
 * Removes records, metadata, and associated resources based on configuration.
 */
public class NetworkCleanWorker extends BaseWorker<NetworkRunningContext> {

	private static Logger logger = LogManager.getLogger(NetworkCleanWorker.class);

	@Override
	public String toString() {
		if (!deleteEntireNetwork)
			return "Cleaner";
		else
			return "Delete";
	}

	@Autowired
	private IValidationStatisticsService validationStatisticsService;

	@Autowired
	private ISnapshotStore snapshotStore;

	@Autowired
	private OAIRecordCatalogRepository catalogRepo;


	/**
	 * Flag indicating whether to delete the entire network or just clean snapshot
	 * data.
	 */
	@Setter
	@Getter
	private boolean deleteEntireNetwork;

	/**
	 * Repository for accessing network entities.
	 */
	@Autowired
	NetworkRepository networkRepository;

	private volatile String status = "Preparing";
	private volatile int totalSnapshots;
	private volatile int processedSnapshots;

	/**
	 * Constructs a new network clean worker with default settings.
	 * By default, only cleans snapshot data without deleting the entire network.
	 */
	public NetworkCleanWorker() {
		deleteEntireNetwork = false;
	};

	@Override
	public void run() {

		Network network = runningContext.getNetwork();
		List<Long> snapshotIds = snapshotStore.listSnapshotsIds(network.getId(), deleteEntireNetwork);
		totalSnapshots = snapshotIds.size();
		processedSnapshots = 0;

		if (!deleteEntireNetwork) {
			var retention = SnapshotRetention.select(snapshotStore, network.getId());
			if (retention.protectedIds().isEmpty()) {
				status = "Skipped: no valid snapshot";
				return;
			}
			// Resolve both protected snapshots before removing any historical data.
			retention.protectedSnapshots(snapshotStore);
			totalSnapshots = (int) snapshotIds.stream().filter(id -> !retention.protectedIds().contains(id)).count();

			for (Long snapshotId : snapshotIds) {
				if (retention.protectedIds().contains(snapshotId)) continue;
				if (stopRequested()) return;
				try {
					var snapshot = retention.requireSnapshot(snapshotStore, snapshotId);
					if (stopRequested()) return;
					// Finish the current snapshot before honoring a stop between snapshots.
					cleanSnapshotStatsData(snapshotId);
					catalogRepo.deleteSnapshot(snapshot);
					snapshotStore.cleanSnapshotData(snapshotId);
				} catch (Exception e) {
					status = "Failed cleaning snapshot " + snapshotId;
					throw new IllegalStateException(status, e);
				}
				processedSnapshots++;
				updateStatus("Cleaning snapshots");
			}
			status = "Completed cleanup: " + processedSnapshots + "/" + totalSnapshots + " snapshots";
		} else {
			logger.info("Deleting the entire network/repository: " + network.getAcronym());

			// limpia todos los snapshots
			for (Long snapshotId : snapshotIds) {
				try {
					cleanSnapshotStatsData(snapshotId);
					catalogRepo.deleteSnapshot(snapshotStore.getSnapshotMetadata(snapshotId));
					snapshotStore.cleanSnapshotData(snapshotId);
					snapshotStore.deleteSnapshot(snapshotId);

				} catch (Exception e) { // Broadened to catch IOException too
					logger.error("Error deleting snapshot " + snapshotId + ": " + e.getMessage(), e);
				}
				processedSnapshots++;
				updateStatus("Deleting snapshots");
			}

			status = "Deleting network record";
			networkRepository.deleteByNetworkID(network.getId());
			status = "Completed network deletion";
			logger.debug("Network/Repository deleted: " + network.getName());
		}

	}

	@Override
	public String getStatus() {
		return status;
	}

	private boolean stopRequested() {
		if (!isCancellationRequested()) return false;
		status = "Cancelled after " + processedSnapshots + " snapshots";
		return true;
	}

	private void updateStatus(String phase) {
		if (totalSnapshots == 0) {
			status = phase + ": no snapshots";
			return;
		}
		int percentage = (int) Math.round((processedSnapshots * 100.0d) / totalSnapshots);
		status = phase + " " + processedSnapshots + "/" + totalSnapshots + " (" + percentage + "%)";
	}


	private void cleanSnapshotStatsData(Long snapshotId) throws ValidationStatisticsException {

		// Delete validation results using new multi-file architecture
		logger.info("CLEAN WORKER: Deleting validation data for snapshot: " + snapshotId);
		validationStatisticsService.deleteValidationStatsObservationsBySnapshotID(snapshotId);
		logger.info("CLEAN WORKER: Successfully deleted validation data for snapshot: " + snapshotId);

	}

}
