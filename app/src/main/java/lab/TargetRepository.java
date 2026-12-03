package lab;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Writes change events into the multi-tenant target database.
 *
 * <p>Every event runs in its own transaction and every write is an idempotent upsert keyed by
 * (tenant_id, legacy_id), so replays, duplicates and Debezium snapshots are harmless.
 */
public class TargetRepository {

    private static final ObjectMapper JSON = new ObjectMapper();
    private final DataSource dataSource;

    public TargetRepository(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    public void apply(ChangeEvent event) {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                switch (event.table()) {
                    case "batch" -> applyBatch(conn, event);
                    case "claim" -> applyClaim(conn, event);
                    case "claim_item" -> applyClaimItem(conn, event);
                    default -> { /* not migrated */ }
                }
                conn.commit();
            } catch (SQLException | RuntimeException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to apply " + event, e);
        }
    }

    // ---- batch -------------------------------------------------------------------------------

    private void applyBatch(Connection conn, ChangeEvent event) throws SQLException {
        JsonNode row = event.row();
        String tenant = event.tenant();
        long legacyId = row.get("id").asLong();

        if (event.isDelete()) {
            // A batch is only removed once no claim references it.
            exec(conn, """
                    DELETE FROM batch b WHERE b.tenant_id = ? AND b.legacy_id = ?
                      AND NOT EXISTS (SELECT 1 FROM claim c WHERE c.batch_id = b.id)""", tenant, legacyId);
            return;
        }

        String insurer = row.get("insurer").asText();
        String number = row.get("number").asText();
        lockCorrelationKey(conn, tenant, insurer, number);

        UUID batchId;
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO batch (tenant_id, legacy_id, insurer, number, status) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (tenant_id, legacy_id)
                DO UPDATE SET insurer = EXCLUDED.insurer, number = EXCLUDED.number, status = EXCLUDED.status
                RETURNING id""")) {
            ps.setString(1, tenant);
            ps.setLong(2, legacyId);
            ps.setString(3, insurer);
            ps.setString(4, number);
            ps.setString(5, row.path("status").asText("OPEN"));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                batchId = rs.getObject(1, UUID.class);
            }
        }

        // Release every claim that was waiting for this batch (same correlation key).
        try (PreparedStatement ps = conn.prepareStatement("""
                DELETE FROM pending_claim WHERE tenant_id = ? AND insurer = ? AND batch_number = ?
                RETURNING payload""")) {
            ps.setString(1, tenant);
            ps.setString(2, insurer);
            ps.setString(3, number);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    upsertClaim(conn, tenant, readJson(rs.getString(1)), batchId);
                }
            }
        }
    }

    // ---- claim -------------------------------------------------------------------------------

    private void applyClaim(Connection conn, ChangeEvent event) throws SQLException {
        JsonNode row = event.row();
        String tenant = event.tenant();
        long legacyId = row.get("id").asLong();

        if (event.isDelete()) {
            exec(conn, "DELETE FROM claim WHERE tenant_id = ? AND legacy_id = ?", tenant, legacyId);
            exec(conn, "DELETE FROM pending_claim WHERE tenant_id = ? AND legacy_id = ?", tenant, legacyId);
            return;
        }

        String insurer = row.get("insurer").asText();
        String batchNumber = row.get("batch_number").asText();
        // Same lock as the batch side: a claim cannot be parked while its batch is being released.
        lockCorrelationKey(conn, tenant, insurer, batchNumber);

        UUID batchId = findBatchId(conn, tenant, insurer, batchNumber);
        if (batchId != null) {
            upsertClaim(conn, tenant, row, batchId);
            exec(conn, "DELETE FROM pending_claim WHERE tenant_id = ? AND legacy_id = ?", tenant, legacyId);
        } else {
            park(conn, tenant, legacyId, insurer, batchNumber, row);
        }
    }

    private void upsertClaim(Connection conn, String tenant, JsonNode row, UUID batchId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO claim (tenant_id, legacy_id, batch_id, patient, amount) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (tenant_id, legacy_id)
                DO UPDATE SET batch_id = EXCLUDED.batch_id, patient = EXCLUDED.patient, amount = EXCLUDED.amount""")) {
            ps.setString(1, tenant);
            ps.setLong(2, row.get("id").asLong());
            ps.setObject(3, batchId);
            ps.setString(4, row.get("patient").asText());
            ps.setBigDecimal(5, new BigDecimal(row.get("amount").asText()));
            ps.executeUpdate();
        }
    }

    private void park(Connection conn, String tenant, long legacyId, String insurer, String batchNumber,
                      JsonNode row) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO pending_claim (tenant_id, legacy_id, insurer, batch_number, payload)
                VALUES (?, ?, ?, ?, ?::jsonb)
                ON CONFLICT (tenant_id, legacy_id)
                DO UPDATE SET insurer = EXCLUDED.insurer, batch_number = EXCLUDED.batch_number,
                              payload = EXCLUDED.payload""")) {
            ps.setString(1, tenant);
            ps.setLong(2, legacyId);
            ps.setString(3, insurer);
            ps.setString(4, batchNumber);
            ps.setString(5, row.toString());
            ps.executeUpdate();
        }
    }

    private UUID findBatchId(Connection conn, String tenant, String insurer, String number) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT id FROM batch WHERE tenant_id = ? AND insurer = ? AND number = ?")) {
            ps.setString(1, tenant);
            ps.setString(2, insurer);
            ps.setString(3, number);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1, UUID.class) : null;
            }
        }
    }

    // ---- claim_item (relaxed FK) -------------------------------------------------------------

    private void applyClaimItem(Connection conn, ChangeEvent event) throws SQLException {
        JsonNode row = event.row();
        String tenant = event.tenant();
        long legacyId = row.get("id").asLong();

        if (event.isDelete()) {
            exec(conn, "DELETE FROM claim_item WHERE tenant_id = ? AND legacy_id = ?", tenant, legacyId);
            return;
        }
        // No parent check on purpose: the reconciler finds and repairs orphans later.
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO claim_item (tenant_id, legacy_id, claim_legacy_id, description, amount)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (tenant_id, legacy_id)
                DO UPDATE SET claim_legacy_id = EXCLUDED.claim_legacy_id,
                              description = EXCLUDED.description, amount = EXCLUDED.amount""")) {
            ps.setString(1, tenant);
            ps.setLong(2, legacyId);
            ps.setLong(3, row.get("claim_id").asLong());
            ps.setString(4, row.get("description").asText());
            ps.setBigDecimal(5, new BigDecimal(row.get("amount").asText()));
            ps.executeUpdate();
        }
    }

    // ---- helpers -----------------------------------------------------------------------------

    /** Serializes work on one correlation key (tenant + insurer + batch number) across threads. */
    private static void lockCorrelationKey(Connection conn, String tenant, String insurer, String number)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            ps.setString(1, tenant + '|' + insurer + '|' + number);
            ps.execute();
        }
    }

    private static void exec(Connection conn, String sql, String tenant, long legacyId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, tenant);
            ps.setLong(2, legacyId);
            ps.executeUpdate();
        }
    }

    private static JsonNode readJson(String json) {
        try {
            return JSON.readTree(json);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
