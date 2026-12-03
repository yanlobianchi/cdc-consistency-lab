package lab;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A Debezium change event (JSON converter, schemas disabled).
 * Topic name is {@code <tenant>.<schema>.<table>}, so the tenant comes from the topic prefix.
 */
public record ChangeEvent(String tenant, String table, String op, JsonNode before, JsonNode after) {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** Returns null for tombstones (null value), which carry no data. */
    public static ChangeEvent parse(String topic, String value) {
        if (value == null) {
            return null;
        }
        String[] parts = topic.split("\\.");
        if (parts.length != 3) {
            throw new IllegalArgumentException("Unexpected topic name: " + topic);
        }
        try {
            JsonNode root = JSON.readTree(value);
            JsonNode payload = root.has("payload") ? root.get("payload") : root;
            return new ChangeEvent(parts[0], parts[2], payload.path("op").asText(),
                    nullIfMissing(payload.get("before")), nullIfMissing(payload.get("after")));
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid change event on " + topic, e);
        }
    }

    private static JsonNode nullIfMissing(JsonNode node) {
        return node == null || node.isNull() ? null : node;
    }

    public boolean isDelete() {
        return "d".equals(op);
    }

    /** Row state to apply: "after" for create/update/read (snapshot), "before" for delete. */
    public JsonNode row() {
        return isDelete() ? before : after;
    }
}
