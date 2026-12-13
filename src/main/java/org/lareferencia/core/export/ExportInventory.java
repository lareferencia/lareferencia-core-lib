package org.lareferencia.core.export;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.sql.*;
import java.util.Objects;

/** Merge two ordered catalog ID streams. Only the new package is writable. */
final class ExportInventory implements AutoCloseable {
    private final Connection db;
    private final PreparedStatement scan, insert, remove;
    private final ExportBaseline base;
    private ResultSet rows;
    private String network;
    private Previous next;
    private long scanned, previous, active, added, updated, unchanged, removed;

    record Previous(String id, String identifier, String hash, Boolean valid, String status) {
        boolean included() { return status.equals("EXPORTED"); }
    }

    ExportInventory(Path output, ExportBaseline base) throws Exception {
        this.base = base;
        db = DriverManager.getConnection("jdbc:sqlite:" + output);
        try {
            try (Statement sql = db.createStatement()) {
                sql.execute("PRAGMA journal_mode=DELETE");
                sql.execute("""
                    CREATE TABLE inventory (
                        network TEXT NOT NULL, catalog_id TEXT NOT NULL, identifier TEXT NOT NULL,
                        metadata_hash TEXT, is_valid INTEGER, status TEXT NOT NULL, action TEXT NOT NULL,
                        PRIMARY KEY(network, catalog_id)) WITHOUT ROWID
                    """);
                sql.execute("""
                    CREATE TABLE removed (
                        network TEXT NOT NULL, catalog_id TEXT NOT NULL, identifier TEXT NOT NULL,
                        metadata_hash TEXT NOT NULL, reason TEXT NOT NULL,
                        PRIMARY KEY(network, catalog_id)) WITHOUT ROWID
                    """);
            }
            try (PreparedStatement attach = db.prepareStatement("ATTACH DATABASE ? AS baseline")) {
                attach.setString(1, base.index().toUri() + "?mode=ro&immutable=1");
                attach.execute();
            }
            String table = base.incremental() ? "inventory" : "records";
            scan = db.prepareStatement("SELECT catalog_id,identifier,metadata_hash,is_valid,status FROM baseline."
                    + table + " WHERE network=? ORDER BY catalog_id");
            insert = db.prepareStatement("INSERT INTO inventory VALUES (?,?,?,?,?,?,?)");
            remove = db.prepareStatement("INSERT INTO removed VALUES (?,?,?,?,?)");
            db.setAutoCommit(false);
        } catch (Exception e) {
            db.close();
            throw e;
        }
    }

    void beginSource(String acronym) throws SQLException {
        network = acronym;
        scan.setString(1, network);
        rows = scan.executeQuery();
        advance();
    }

    private void advance() throws SQLException {
        if (!rows.next()) {
            next = null;
            return;
        }
        scanned++;
        next = new Previous(rows.getString(1), rows.getString(2), rows.getString(3),
                rows.getObject(4) == null ? null : rows.getBoolean(4), rows.getString(5));
        if (next.included()) {
            if (next.hash() == null || next.hash().isBlank()) throw new SQLException("Missing baseline metadata hash");
            previous++;
        } else if (!next.status().equals("FILTERED")) {
            throw new SQLException("Invalid baseline status: " + next.status());
        }
    }

    Previous match(ExportCatalogReader.Row row) throws SQLException {
        while (next != null && next.id().compareTo(row.id()) < 0) {
            retire(next, "ABSENT");
            advance();
        }
        if (next == null || !next.id().equals(row.id())) return null;
        if (!next.identifier().equals(row.identifier()))
            throw new SQLException("OAI identifier changed for " + network + "/" + row.id());
        Previous match = next;
        advance();
        return match;
    }

    /** The same profile gives the same recordFilter decision for unchanged input. */
    boolean reuse(Previous old, ExportCatalogReader.Row row, String hash, boolean validOnly) throws SQLException {
        if (old == null || !Objects.equals(old.hash(), hash)
                || (validOnly && !Objects.equals(old.valid(), row.valid()))) return false;
        if (old.included()) unchanged++;
        write(row, hash, old.status(), "KEEP");
        return true;
    }

    void record(Previous old, ExportCatalogReader.Row row, String hash, String status) throws SQLException {
        String action = status;
        if (status.equals("EXPORTED")) {
            if (old != null && old.included()) {
                action = "UPDATE";
                updated++;
            } else {
                action = "ADD";
                added++;
            }
        } else if (status.equals("FILTERED") && old != null) {
            retire(old, "FILTERED");
        }
        write(row, hash, status, action);
    }

    private void write(ExportCatalogReader.Row row, String hash, String status, String action) throws SQLException {
        insert.setString(1, network);
        insert.setString(2, row.id());
        insert.setString(3, row.identifier());
        insert.setString(4, hash);
        insert.setObject(5, row.valid());
        insert.setString(6, status);
        insert.setString(7, action);
        insert.executeUpdate();
        active++;
    }

    private void retire(Previous old, String reason) throws SQLException {
        if (!old.included()) return;
        remove.setString(1, network);
        remove.setString(2, old.id());
        remove.setString(3, old.identifier());
        remove.setString(4, old.hash());
        remove.setString(5, reason);
        remove.executeUpdate();
        removed++;
    }

    void endSource() throws SQLException, InterruptedException {
        while (next != null) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Export interrupted");
            retire(next, "ABSENT");
            advance();
        }
        rows.close();
    }

    void finish(ObjectNode info, long exported, long errors) throws SQLException {
        long current = added + updated + unchanged;
        if (scanned != base.active() || previous != base.included() || added + updated != exported
                || (errors == 0 && current != previous + added - removed))
            throw new SQLException("Incremental inventory counts do not reconcile");
        info.put("active", active).put("previous", previous).put("current", current)
                .put("added", added).put("updated", updated).put("unchanged", unchanged).put("removed", removed);
        db.commit();
    }

    @Override public void close() throws SQLException {
        db.close();
    }
}
