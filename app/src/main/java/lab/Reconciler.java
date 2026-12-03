package lab;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Finds data that went missing on the way (lost events, failed writes, a connector restarted
 * from the wrong offset) and asks Debezium to send it again through an incremental snapshot,
 * by inserting a row into the legacy database's signaling table.
 *
 * <p>Late data and lost data are treated the same way on purpose: since every write downstream
 * is an idempotent upsert, an unnecessary snapshot only costs a few duplicate events.
 */
public class Reconciler {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final DataSource target;
    private final Map<String, DataSource> legacyByTenant;
    private final Duration pendingTimeout;

    public Reconciler(DataSource target, Map<String, DataSource> legacyByTenant, Duration pendingTimeout) {
        this.target = target;
        this.legacyByTenant = legacyByTenant;
        this.pendingTimeout = pendingTimeout;
    }

    public record Report(Map<String, List<Long>> missingClaims, Map<String, List<String[]>> missingBatches) {
        public int signals() {
            return missingClaims.size() + missingBatches.size();
        }
    }

    public Report run() throws SQLException {
        Map<String, List<Long>> missingClaims = orphanItemParents();
        Map<String, List<String[]>> missingBatches = stalePendingBatches();

        for (var e : missingClaims.entrySet()) {
            String ids = e.getValue().stream().map(String::valueOf).collect(Collectors.joining(","));
            signal(e.getKey(), "public.claim", "id IN (" + ids + ")");
        }
        for (var e : missingBatches.entrySet()) {
            String keys = e.getValue().stream()
                    .map(k -> "(" + quote(k[0]) + "," + quote(k[1]) + ")")
                    .collect(Collectors.joining(","));
            signal(e.getKey(), "public.batch", "(insurer, number) IN (" + keys + ")");
        }
        return new Report(missingClaims, missingBatches);
    }

    /** Layer 1: claim items whose parent claim is neither in the target nor waiting. */
    Map<String, List<Long>> orphanItemParents() throws SQLException {
        Map<String, List<Long>> result = new LinkedHashMap<>();
        try (Connection conn = target.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                     SELECT DISTINCT i.tenant_id, i.claim_legacy_id
                     FROM claim_item i
                     LEFT JOIN claim c ON c.tenant_id = i.tenant_id AND c.legacy_id = i.claim_legacy_id
                     LEFT JOIN pending_claim p ON p.tenant_id = i.tenant_id AND p.legacy_id = i.claim_legacy_id
                     WHERE c.legacy_id IS NULL AND p.legacy_id IS NULL
                     ORDER BY 1, 2""");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                result.computeIfAbsent(rs.getString(1), t -> new ArrayList<>()).add(rs.getLong(2));
            }
        }
        return result;
    }

    /** Layer 2: claims waiting longer than the timeout, meaning their batch probably got lost. */
    Map<String, List<String[]>> stalePendingBatches() throws SQLException {
        Map<String, List<String[]>> result = new LinkedHashMap<>();
        try (Connection conn = target.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                     SELECT DISTINCT tenant_id, insurer, batch_number FROM pending_claim
                     WHERE parked_at < now() - make_interval(secs => ?)
                     ORDER BY 1, 2, 3""")) {
            ps.setLong(1, pendingTimeout.toSeconds());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.computeIfAbsent(rs.getString(1), t -> new ArrayList<>())
                            .add(new String[]{rs.getString(2), rs.getString(3)});
                }
            }
        }
        return result;
    }

    private void signal(String tenant, String collection, String filter) throws SQLException {
        DataSource legacy = legacyByTenant.get(tenant);
        if (legacy == null) {
            throw new IllegalStateException("No legacy database configured for " + tenant);
        }
        ObjectNode data = JSON.createObjectNode();
        data.putArray("data-collections").add(collection);
        data.put("type", "incremental");
        ObjectNode condition = data.putArray("additional-conditions").addObject();
        condition.put("data-collection", collection);
        condition.put("filter", filter);

        try (Connection conn = legacy.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO debezium_signal (id, type, data) VALUES (?, 'execute-snapshot', ?)")) {
            ps.setString(1, UUID.randomUUID().toString());
            ps.setString(2, data.toString());
            ps.executeUpdate();
        }
    }

    private static String quote(String value) {
        return "'" + value.replace("'", "''") + "'";
    }
}
