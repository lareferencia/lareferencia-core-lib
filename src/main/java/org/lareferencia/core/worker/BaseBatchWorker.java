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

package org.lareferencia.core.worker;

import lombok.Getter;
import lombok.Setter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Page;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import java.util.List;

/**
 * Base implementation for batch workers that process items in pages.
 * <p>
 * Provides transaction management, pagination support, and progress tracking
 * for workers that iterate through large datasets.
 * </p>
 * 
 * @param <I> the type of items being processed
 * @param <C> the running context type
 * @author LA Referencia Team
 * @see IBatchWorker
 * @see BaseWorker
 */
public abstract class BaseBatchWorker<I, C extends IRunningContext> extends BaseWorker<C>
		implements IBatchWorker<I, C> {

	private static Logger logger = LogManager.getLogger(BaseBatchWorker.class);

	@Autowired
	private PlatformTransactionManager transactionManager;

	private static final int DEFAULT_PAGE_SIZE = 100;

	@Getter
	@Setter
	private int pageSize = DEFAULT_PAGE_SIZE;

	/**
	 * Paginator for iterating through items in pages.
	 */
	@Setter
	protected IPaginator<I> paginator;

	/**
	 * Total number of pages to process.
	 */
	@Getter
	private int totalPages = 1;

	/**
	 * Current page number being processed.
	 */
	@Getter
	private int actualPage = 0;

	private volatile boolean wasStopped = false;

	/**
	 * Creates a batch worker with the specified context.
	 * 
	 * @param context the running context
	 */
	public BaseBatchWorker(C context) {
		super(context);
	}

	/**
	 * Creates a batch worker with no initial context.
	 */
	public BaseBatchWorker() {
		super();
	}

	/**
	 * En caso de que varios threads quieran correr una misma instancia de este
	 * worker se asegura la exclusión
	 */
	@Override
	@Transactional(propagation = Propagation.NOT_SUPPORTED) // we're going to handle transactions manually
	public synchronized void run() {

		DefaultTransactionDefinition definition = new DefaultTransactionDefinition();
		definition.setIsolationLevel(TransactionDefinition.ISOLATION_DEFAULT);

		logger.info("WORKER: " + getName() + " :: START processing: " + runningContext.toString());

		if (isCancellationRequested()) return;
		preRun();

		if (paginator != null) {

			totalPages = paginator.getTotalPages();

			for (actualPage = paginator.getStartingPage(); actualPage <= totalPages && !wasStopped && !isCancellationRequested(); actualPage++) {

				TransactionStatus transactionStatus = null;

				logger.info("WORKER: " + getName() + " :: Processing page: " + actualPage + " of " + totalPages);

				try {

					transactionStatus = transactionManager.getTransaction(definition);

					prePage();

					Page<I> page = paginator.nextPage();
					List<I> items = page.getContent();
					if (items.isEmpty()) {
						logger.info("WORKER: " + getName() + " :: No items returned for page: " + actualPage
								+ " of " + totalPages + ". Stopping pagination.");
						transactionManager.commit(transactionStatus);
						break;
					}

					preparePageItems(items);
					for (I item : items) {

						if (wasStopped || isCancellationRequested())
							break; // detiene el ciclo si fue detenida

						try {
							processItem(item);
						} catch (Exception e) {
							throw new WorkerRuntimeException("Runtime error processing in item: " + item.toString()
									+ " : " + e.getClass().toString() + "::" + e.getMessage(), e);
						}

					}

					if (!wasStopped && !isCancellationRequested()) { // if wasnt stopped in the middle of the page
						postPage();
						transactionManager.commit(transactionStatus);
					} else
						transactionManager.rollback(transactionStatus);

				} catch (Exception e) {
					String errorMessage = "BatchWorker runtime error processing in page: " + actualPage + " : " + e.getMessage();
					if (shouldSuppressPageExceptionStackTrace(e)) {
						logger.error(errorMessage);
					} else {
						logger.error(errorMessage, e);
					}
					recordExecutionFailure(e);
					onPageFailure(e);
					this.stop();
                    if (transactionStatus != null && !transactionStatus.isCompleted()) {
                        try {
                            transactionManager.rollback(transactionStatus);
                        } catch (RuntimeException rollbackFailure) {
                            e.addSuppressed(rollbackFailure);
                            logger.error("Rollback failed after page processing error", rollbackFailure);
                        }
                    }

					if (!shouldSuppressPageExceptionStackTrace(e)) {
						Thread t = Thread.currentThread();
						t.getUncaughtExceptionHandler().uncaughtException(t, new WorkerRuntimeException(errorMessage, e));
					}
				}

			}

			if (!wasStopped && !isCancellationRequested())
				postRun();

		}
		logger.info("WORKER: " + getName() + " :: END processing " + runningContext.toString());
	}

	/**
	 * Cleanup actions after all batch processing completes.
	 */
	protected abstract void postRun();

	/**
	 * Initialization actions before batch processing starts.
	 */
	protected abstract void preRun();

	@Override
	public void stop() {
		wasStopped = true;
		super.stop();
	}

	@Override
	public double getCompletionRate() {
		return (totalPages == 0) ? 1d : Double.valueOf(actualPage) / totalPages;
	}

	/**
	 * Default live status for paginated workers. Concrete workers can add
	 * domain-specific counters, but every batch worker reports its page-level
	 * progress even when it has no custom implementation.
	 */
	@Override
	public String getStatus() {
		if (paginator == null) {
			return "Preparing pagination";
		}
		if (totalPages <= 0) {
			return "No items to process";
		}
		int completedPages = Math.max(0, Math.min(actualPage, totalPages));
		int percentage = (int) Math.round((completedPages * 100.0d) / totalPages);
		return "Processing page " + completedPages + "/" + totalPages + " (" + percentage + "%)";
	}

	/** Load shared data for a nonempty page inside its transaction, before processing items. */
	protected void preparePageItems(List<I> items) {
	}

	protected boolean shouldSuppressPageExceptionStackTrace(Exception e) {
		return false;
	}

	protected void onPageFailure(Exception e) {
	}

}
