/*
 *   Copyright (c) 2013-2025. LA Referencia / Red CLARA and others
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

package org.lareferencia.core.repository.catalog;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import java.util.List;
import java.util.Spliterator;
import java.util.Optional;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import javax.sql.DataSource;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.metadata.SnapshotMetadata;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

/**
 * Repositorio JDBC para catálogo OAI en SQLite.
 * 
 * OPERACIONES PRINCIPALES:
 * - upsertRecord(): upsert que clasifica el delta de harvesting
 * - upsertBatch(): Batch upsert con transacción
 * - streamAll(): Streaming de todos los registros para validación
 * - count(): Conteo de registros
 * 
 * THREAD SAFETY:
 * - Cada snapshot tiene su propia conexión via CatalogDatabaseManager
 * - Batch operations usan transacciones
 * - No cachear conexiones entre operaciones
 */
@Repository
public class OAIRecordCatalogRepository {

    private static final Logger logger = LogManager.getLogger(OAIRecordCatalogRepository.class);

    private static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE_TIME;

    @Value("${catalog.batch.size:5000}")
    private int batchSize;

    @Autowired
    private CatalogDatabaseManager dbManager;

    // SQL Statements
    private static final String UPSERT_ACTIVE_SQL = """
            INSERT INTO oai_record (id, identifier, datestamp, original_metadata_hash, deleted, change_type)
            VALUES (?, ?, ?, ?, 0, 'N')
            ON CONFLICT(id) DO UPDATE SET
                identifier = excluded.identifier,
                datestamp = excluded.datestamp,
                original_metadata_hash = excluded.original_metadata_hash,
                deleted = 0,
                change_type = CASE
                    WHEN oai_record.change_type IN ('N', 'U') THEN oai_record.change_type
                    WHEN oai_record.deleted = 1
                      OR oai_record.original_metadata_hash IS NOT excluded.original_metadata_hash THEN 'U'
                    ELSE NULL
                END
            """;

    private static final String UPSERT_DELETED_SQL = """
            INSERT INTO oai_record (id, identifier, datestamp, original_metadata_hash, deleted, change_type)
            VALUES (?, ?, ?, ?, 1, 'D')
            ON CONFLICT(id) DO UPDATE SET
                identifier = excluded.identifier,
                datestamp = excluded.datestamp,
                original_metadata_hash = excluded.original_metadata_hash,
                deleted = 1,
                change_type = CASE
                    WHEN oai_record.deleted = 0 THEN 'D'
                    ELSE oai_record.change_type
                END
            """;

    // Full scans have no delta. Project a null change type even on pre-delta catalogs.
    private static final String SELECT_ALL_SQL = """
            SELECT id, identifier, datestamp, original_metadata_hash, deleted, NULL AS change_type
            FROM oai_record
            """;

    private static final String SELECT_NOT_DELETED_SQL = SELECT_ALL_SQL + " WHERE deleted = 0";

    private static final String SELECT_CHANGED_SQL = """
            SELECT id, identifier, datestamp, original_metadata_hash, deleted, change_type
            FROM oai_record
            WHERE change_type IS NOT NULL
            """;

    private static final String COUNT_SQL = "SELECT COUNT(*) FROM oai_record";

    private static final String COUNT_NOT_DELETED_SQL = "SELECT COUNT(*) FROM oai_record WHERE deleted = 0";

    private static final String COUNT_CHANGED_SQL = "SELECT COUNT(*) FROM oai_record WHERE change_type IS NOT NULL";

    // ============================================================================
    // INITIALIZATION
    // ============================================================================

    /**
     * Inicializa snapshot para escritura.
     * Para incremental: copia catálogo anterior.
     * 
     * @param metadata           Metadata del snapshot
     * @param previousSnapshotId ID del snapshot anterior (null para full
     *                           harvesting)
     * @throws IOException si falla la inicialización
     */
    public void initializeSnapshot(SnapshotMetadata metadata, Long previousSnapshotId) throws IOException {
        dbManager.initializeSnapshot(metadata, previousSnapshotId);
        logger.info("CATALOG REPO: Snapshot {} initialized", metadata.getSnapshotId());
    }

    /**
     * Abre un snapshot existente para lectura.
     * Usado por ValidationWorker y otros workers que necesitan leer de un catálogo
     * previamente creado durante el harvesting.
     * 
     * @param metadata Metadata del snapshot a abrir
     * @throws IOException si el catálogo no existe o falla la apertura
     */
    public void openSnapshotForRead(SnapshotMetadata metadata) throws IOException {
        dbManager.openSnapshotForRead(metadata);
        logger.info("CATALOG REPO: Snapshot {} opened for read", metadata.getSnapshotId());
    }

    // ============================================================================
    // WRITE OPERATIONS
    // ============================================================================

    /**
     * Upsert de un registro que calcula el tipo de cambio en SQLite.
     * Una inserción es {@code N}; un registro activo existente con metadata
     * distinta o que estaba eliminado es {@code U}; una cabecera deleted es
     * {@code D}. Un hash igual mantiene el registro sin cambio.
     * 
     * @param snapshotId ID del snapshot
     * @param record     Registro a insertar/actualizar
     */
    public void upsertRecord(Long snapshotId, OAIRecord record) {
        DataSource ds = dbManager.getDataSource(snapshotId);
        if (ds == null) {
            throw new IllegalStateException("Snapshot " + snapshotId + " not initialized");
        }

        try (Connection conn = ds.getConnection();
                PreparedStatement stmt = conn.prepareStatement(sqlFor(record))) {

            setRecordParameters(stmt, record);
            stmt.executeUpdate();

        } catch (SQLException e) {
            logger.error("CATALOG REPO: Error upserting record {}", record.getIdentifier(), e);
            throw new RuntimeException("Failed to upsert record", e);
        }
    }

    /**
     * Batch upsert with transaction.
     * More efficient for bulk operations.
     * 
     * @param snapshotId Snapshot ID
     * @param records    List of records to insert/update
     */
    public void upsertBatch(Long snapshotId, List<OAIRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }

        DataSource ds = dbManager.getDataSource(snapshotId);
        if (ds == null) {
            throw new IllegalStateException("Snapshot " + snapshotId + " not initialized");
        }

        long startTime = System.currentTimeMillis();
        int totalRecords = records.size();

        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);

            try (PreparedStatement activeStmt = conn.prepareStatement(UPSERT_ACTIVE_SQL);
                    PreparedStatement deletedStmt = conn.prepareStatement(UPSERT_DELETED_SQL)) {
                int count = 0;
                for (OAIRecord record : records) {
                    PreparedStatement stmt = record.isDeleted() ? deletedStmt : activeStmt;
                    setRecordParameters(stmt, record);
                    stmt.addBatch();
                    count++;

                    // Execute batch every N records
                    if (count % batchSize == 0) {
                        activeStmt.executeBatch();
                        deletedStmt.executeBatch();
                        logger.debug("CATALOG REPO: Executed batch of {} records", batchSize);
                    }
                }

                // Execute remaining records
                if (count % batchSize != 0) {
                    activeStmt.executeBatch();
                    deletedStmt.executeBatch();
                }

                conn.commit();

                long elapsedMs = System.currentTimeMillis() - startTime;
                double recordsPerSec = totalRecords / (elapsedMs / 1000.0);
                logger.debug("CATALOG REPO: Committed {} records in {}ms ({} records/sec)",
                        totalRecords, elapsedMs, String.format("%.1f", recordsPerSec));

            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }

        } catch (SQLException e) {
            logger.error("CATALOG REPO: Error in batch upsert", e);
            throw new RuntimeException("Failed to upsert batch", e);
        }
    }

    /**
     * Closes snapshot connection.
     * Logs final statistics before closing.
     * 
     * @param snapshotId Snapshot ID
     */
    public void finalizeSnapshot(Long snapshotId) {
        // Get statistics before closing
        long totalRecords = count(snapshotId);
        long notDeletedRecords = countNotDeleted(snapshotId);
        long deletedRecords = totalRecords - notDeletedRecords;

        dbManager.closeDataSource(snapshotId);

        logger.info("CATALOG REPO: Snapshot {} finalized - Total: {} records (Active: {}, Deleted: {})",
                snapshotId, totalRecords, notDeletedRecords, deletedRecords);
    }

    /**
     * Closes a snapshot DataSource without logging write-finalization statistics.
     * Intended for read-only use cases such as exports or validation.
     *
     * @param snapshotId Snapshot ID
     */
    public void closeSnapshot(Long snapshotId) {
        dbManager.closeDataSource(snapshotId);
        logger.debug("CATALOG REPO: Snapshot {} closed", snapshotId);
    }

    // ============================================================================
    // READ OPERATIONS
    // ============================================================================

    /**
     * Stream de todos los registros (incluyendo deleted).
     * No carga todo en memoria - ideal para datasets grandes.
     * 
     * @param metadata Metadata del snapshot
     * @return Stream de registros
     */
    public Stream<OAIRecord> streamAll(SnapshotMetadata metadata) {
        return streamRecords(metadata, SELECT_ALL_SQL);
    }

    /** Required reads must never treat an unavailable catalog as an empty snapshot. */
    public Stream<OAIRecord> streamAllRequired(SnapshotMetadata metadata) {
        return streamRecords(metadata, SELECT_ALL_SQL, true);
    }

    /**
     * Stream de registros no eliminados.
     * 
     * @param metadata Metadata del snapshot
     * @return Stream de registros no eliminados
     */
    public Stream<OAIRecord> streamNotDeleted(SnapshotMetadata metadata) {
        // Most rows are active. Avoid visiting the deleted index and then the table for each row.
        return streamRecords(metadata, SELECT_ALL_SQL + " WHERE likely(deleted = 0)");
    }

    /**
     * Stream de registros nuevos, actualizados o eliminados durante la cosecha
     * actual.
     */
    public Stream<OAIRecord> streamChanged(SnapshotMetadata metadata) {
        return streamRecords(metadata, SELECT_CHANGED_SQL);
    }

    /** Historical snapshots without a delta column require a full validation. */
    public boolean supportsChanges(SnapshotMetadata metadata) throws SQLException {
        try (var conn = dbManager.readOnlyDataSource(metadata).getConnection();
             var stmt = conn.createStatement();
             var columns = stmt.executeQuery("PRAGMA table_info(oai_record)")) {
            while (columns.next()) {
                if ("change_type".equalsIgnoreCase(columns.getString("name"))) return true;
            }
            return false;
        }
    }

    public Stream<OAIRecord> streamChangedDeleted(SnapshotMetadata metadata) {
        return streamRecords(metadata, SELECT_CHANGED_SQL + " AND deleted = 1", true);
    }

    public Stream<OAIRecord> streamChangedActive(SnapshotMetadata metadata) {
        return streamRecords(metadata, SELECT_CHANGED_SQL + " AND likely(deleted = 0)", true);
    }

    /**
     * Conteo de registros totales.
     * 
     * @param snapshotId ID del snapshot
     * @return Número total de registros
     */
    public long count(Long snapshotId) {
        return executeCount(snapshotId, COUNT_SQL);
    }

    /**
     * Conteo de registros no eliminados.
     * 
     * @param snapshotId ID del snapshot
     * @return Número de registros no eliminados
     */
    public long countNotDeleted(Long snapshotId) {
        return executeCount(snapshotId, COUNT_NOT_DELETED_SQL);
    }

    /**
     * Cuenta registros que cambiaron durante la cosecha actual.
     */
    public long countChanged(Long snapshotId) {
        return executeCount(snapshotId, COUNT_CHANGED_SQL);
    }

    /**
     * Verifica si hay un DataSource activo para el snapshot.
     */
    public boolean hasActiveManager(Long snapshotId) {
        return dbManager.hasActiveDataSource(snapshotId);
    }

    // ============================================================================
    // CLEANUP
    // ============================================================================

    /**
     * Elimina la base de datos del snapshot.
     * 
     * @param metadata Metadata del snapshot
     * @throws IOException si falla la eliminación
     */
    public void deleteSnapshot(SnapshotMetadata metadata) throws IOException {
        dbManager.deleteDatabase(metadata);
        logger.info("CATALOG REPO: Deleted catalog for snapshot {}", metadata.getSnapshotId());
    }

    // ============================================================================
    // PRIVATE METHODS
    // ============================================================================

    /**
     * Configura los parámetros del PreparedStatement con los datos del record.
     */
    private void setRecordParameters(PreparedStatement stmt, OAIRecord record) throws SQLException {
        stmt.setString(1, record.getId());
        stmt.setString(2, record.getIdentifier());
        stmt.setString(3, record.getDatestamp() != null
                ? record.getDatestamp().format(ISO_FORMATTER)
                : null);
        stmt.setString(4, record.getOriginalMetadataHash());
    }

    /** A null identifier selects a repeatable sample from the active harvest. */
    public Optional<OAIRecord> findActiveRecord(SnapshotMetadata snapshot, String identifier) throws SQLException {
        String sql = SELECT_NOT_DELETED_SQL + (identifier == null ? " ORDER BY id LIMIT 1" : " AND identifier = ?");
        try (Connection connection = dbManager.readOnlyDataSource(snapshot).getConnection();
                PreparedStatement query = connection.prepareStatement(sql)) {
            if (identifier != null) query.setString(1, identifier);
            try (ResultSet rows = query.executeQuery()) {
                return rows.next() ? Optional.of(mapRowToRecord(rows)) : Optional.empty();
            }
        }
    }

    /**
     * Convierte un ResultSet row a OAIRecord.
     */
    private OAIRecord mapRowToRecord(ResultSet rs) throws SQLException {
        OAIRecord record = new OAIRecord();
        record.setId(rs.getString("id"));
        record.setIdentifier(rs.getString("identifier"));

        String datestampStr = rs.getString("datestamp");
        if (datestampStr != null) {
            record.setDatestamp(LocalDateTime.parse(datestampStr, ISO_FORMATTER));
        }

        record.setOriginalMetadataHash(rs.getString("original_metadata_hash"));
        record.setDeleted(rs.getInt("deleted") == 1);
        record.setChangeType(rs.getString("change_type"));
        return record;
    }

    private String sqlFor(OAIRecord record) {
        return record.isDeleted() ? UPSERT_DELETED_SQL : UPSERT_ACTIVE_SQL;
    }

    /**
     * Ejecuta query de conteo.
     */
    private long executeCount(Long snapshotId, String sql) {
        DataSource ds = dbManager.getDataSource(snapshotId);
        if (ds == null) {
            logger.warn("CATALOG REPO: DataSource not found for snapshot {}", snapshotId);
            return 0;
        }

        try (Connection conn = ds.getConnection();
                PreparedStatement stmt = conn.prepareStatement(sql);
                ResultSet rs = stmt.executeQuery()) {

            if (rs.next()) {
                return rs.getLong(1);
            }
            return 0;

        } catch (SQLException e) {
            logger.error("CATALOG REPO: Error counting records", e);
            throw new RuntimeException("Failed to count records", e);
        }
    }

    /**
     * Crea un Stream desde una query SQL.
     * El Stream debe ser cerrado después de uso para liberar recursos.
     */
    private Stream<OAIRecord> streamRecords(SnapshotMetadata metadata, String sql) {
        return streamRecords(metadata, sql, false);
    }

    private Stream<OAIRecord> streamRecords(SnapshotMetadata metadata, String sql, boolean required) {
        Long snapshotId = metadata.getSnapshotId();
        DataSource ds = dbManager.getDataSource(snapshotId);

        if (ds == null) {
            if (required) throw new IllegalStateException("Required catalog is not open for snapshot " + snapshotId);
            logger.warn("CATALOG REPO: DataSource not found for snapshot {}", snapshotId);
            return Stream.empty();
        }

        try {
            Connection conn = ds.getConnection();
            PreparedStatement stmt = conn.prepareStatement(sql);
            ResultSet rs = stmt.executeQuery();

            // Crear iterator que lee del ResultSet
            Iterator<OAIRecord> iterator = new Iterator<>() {
                private OAIRecord next = null;
                private boolean hasNext = false;
                private boolean done = false;

                @Override
                public boolean hasNext() {
                    if (done)
                        return false;
                    if (hasNext)
                        return true;

                    try {
                        if (rs.next()) {
                            next = mapRowToRecord(rs);
                            hasNext = true;
                            return true;
                        } else {
                            done = true;
                            closeResources();
                            return false;
                        }
                    } catch (SQLException e) {
                        done = true;
                        closeResources();
                        throw new RuntimeException("Error reading records", e);
                    }
                }

                @Override
                public OAIRecord next() {
                    if (!hasNext()) {
                        throw new java.util.NoSuchElementException();
                    }
                    hasNext = false;
                    return next;
                }

                private void closeResources() {
                    try {
                        rs.close();
                    } catch (Exception ignored) {
                    }
                    try {
                        stmt.close();
                    } catch (Exception ignored) {
                    }
                    try {
                        conn.close();
                    } catch (Exception ignored) {
                    }
                }
            };

            // Crear Stream con onClose para liberar recursos
            Spliterator<OAIRecord> spliterator = Spliterators.spliteratorUnknownSize(
                    iterator, Spliterator.ORDERED | Spliterator.NONNULL);

            return StreamSupport.stream(spliterator, false)
                    .onClose(() -> {
                        try {
                            rs.close();
                        } catch (Exception ignored) {
                        }
                        try {
                            stmt.close();
                        } catch (Exception ignored) {
                        }
                        try {
                            conn.close();
                        } catch (Exception ignored) {
                        }
                    });

        } catch (SQLException e) {
            logger.error("CATALOG REPO: Error creating record stream", e);
            throw new RuntimeException("Failed to stream records", e);
        }
    }
}
