package lab;

import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the topology against a real PostgreSQL (Testcontainers) with Debezium-shaped events,
 * covering out-of-order delivery, replays, deletes, races and reconciliation.
 */
@Testcontainers
class ConsistencyTest {

    @Container
    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine");

    static PGSimpleDataSource target;
    static PGSimpleDataSource legacyA;

    TopologyTestDriver driver;

    @BeforeAll
    static void schema() throws Exception {
        target = dataSource(PG.getDatabaseName());
        sql(target, Files.readString(Path.of("../target/init.sql")));
        sql(target, "CREATE DATABASE legacy_a");
        legacyA = dataSource("legacy_a");
        sql(legacyA, Files.readString(Path.of("../legacy/schema.sql.inc")));
    }

    @BeforeEach
    void start() throws Exception {
        sql(target, "TRUNCATE claim_item, claim, pending_claim, batch");
        sql(legacyA, "TRUNCATE debezium_signal");
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        driver = new TopologyTestDriver(Topology.build(new TargetRepository(target)), props);
    }

    @AfterEach
    void stop() {
        driver.close();
    }

    @Test
    void claimArrivingBeforeItsBatchWaitsAndIsReleased() throws Exception {
        send("claim", create(claim(10, "ACME", "B-1", "Ana", "100.00")));
        assertEquals(0, count("SELECT count(*) FROM claim"));
        assertEquals(1, count("SELECT count(*) FROM pending_claim"));

        send("batch", create(batch(1, "ACME", "B-1")));
        assertEquals(1, count("SELECT count(*) FROM claim"));
        assertEquals(0, count("SELECT count(*) FROM pending_claim"));
        assertEquals(1, count("""
                SELECT count(*) FROM claim c JOIN batch b ON b.id = c.batch_id
                WHERE c.legacy_id = 10 AND b.legacy_id = 1"""));
    }

    @Test
    void replayingTheSameEventsIsHarmless() throws Exception {
        for (int i = 0; i < 3; i++) {
            send("batch", create(batch(1, "ACME", "B-1")));
            send("claim", create(claim(10, "ACME", "B-1", "Ana", "100.00")));
            send("claim_item", create(item(100, 10, "X-ray", "40.00")));
        }
        send("claim", update(claim(10, "ACME", "B-1", "Ana", "120.00")));

        assertEquals(1, count("SELECT count(*) FROM batch"));
        assertEquals(1, count("SELECT count(*) FROM claim"));
        assertEquals(1, count("SELECT count(*) FROM claim_item"));
        assertEquals(120, count("SELECT amount::int FROM claim"));
    }

    @Test
    void tenantsWithTheSameLegacyIdsStayIsolated() throws Exception {
        send("batch", create(batch(1, "ACME", "B-1")));
        send("tenant_b.public.batch", create(batch(1, "ACME", "B-1")));
        send("claim", create(claim(10, "ACME", "B-1", "Ana", "100.00")));
        send("tenant_b.public.claim", create(claim(10, "ACME", "B-1", "Bia", "50.00")));

        assertEquals(2, count("SELECT count(*) FROM batch"));
        assertEquals(2, count("SELECT count(*) FROM claim c JOIN batch b ON b.id = c.batch_id "
                + "AND b.tenant_id = c.tenant_id"));
    }

    @Test
    void deletingAWaitingClaimRemovesItFromTheWaitingArea() throws Exception {
        send("claim", create(claim(10, "ACME", "B-1", "Ana", "100.00")));
        send("claim", delete(claim(10, "ACME", "B-1", "Ana", "100.00")));
        send("claim", null); // tombstone
        send("batch", create(batch(1, "ACME", "B-1")));

        assertEquals(0, count("SELECT count(*) FROM pending_claim"));
        assertEquals(0, count("SELECT count(*) FROM claim"));
    }

    @Test
    void concurrentBatchAndClaimNeverLeaveAClaimStuck() throws Exception {
        TargetRepository repository = new TargetRepository(target);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 50; i++) {
                String number = "R-" + i;
                ChangeEvent batch = ChangeEvent.parse("tenant_a.public.batch", create(batch(i, "ACME", number)));
                ChangeEvent claim = ChangeEvent.parse("tenant_a.public.claim",
                        create(claim(1000 + i, "ACME", number, "P", "1.00")));
                Future<?> a = pool.submit(() -> repository.apply(batch));
                Future<?> b = pool.submit(() -> repository.apply(claim));
                a.get();
                b.get();
            }
        } finally {
            pool.shutdown();
        }
        assertEquals(50, count("SELECT count(*) FROM claim"));
        assertEquals(0, count("SELECT count(*) FROM pending_claim"));
    }

    @Test
    void reconcilerAsksDebeziumToResendWhatIsMissing() throws Exception {
        // Item whose claim event was lost.
        send("claim_item", create(item(100, 77, "X-ray", "40.00")));
        // Claim waiting for a batch event that was lost.
        send("claim", create(claim(10, "ACME", "B-9", "Ana", "100.00")));
        sql(target, "UPDATE pending_claim SET parked_at = now() - interval '10 minutes'");
        // Item whose claim is only waiting: not an orphan, no signal for it.
        send("claim_item", create(item(101, 10, "Lab", "10.00")));

        Reconciler.Report report = new Reconciler(target, Map.of("tenant_a", legacyA), Duration.ofMinutes(5)).run();

        assertEquals(Map.of("tenant_a", List.of(77L)), report.missingClaims());
        assertEquals(2, report.signals());
        try (Connection c = legacyA.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT type, data FROM debezium_signal ORDER BY data")) {
            assertTrue(rs.next());
            assertEquals("execute-snapshot", rs.getString(1));
            assertTrue(rs.getString(2).contains("(insurer, number) IN (('ACME','B-9'))"), rs.getString(2));
            assertTrue(rs.next());
            assertTrue(rs.getString(2).contains("id IN (77)"), rs.getString(2));
        }

        // The snapshot re-sends the lost rows; everything converges.
        send("batch", read(batch(9, "ACME", "B-9")));
        send("claim", read(claim(77, "ACME", "B-9", "Caio", "40.00")));
        Reconciler.Report second = new Reconciler(target, Map.of("tenant_a", legacyA), Duration.ofMinutes(5)).run();
        assertEquals(0, second.signals());
        assertEquals(2, count("SELECT count(*) FROM claim"));
    }

    // ---- helpers -----------------------------------------------------------------------------

    private void send(String tableOrTopic, String value) {
        String topic = tableOrTopic.contains(".") ? tableOrTopic : "tenant_a.public." + tableOrTopic;
        TestInputTopic<String, String> in =
                driver.createInputTopic(topic, new StringSerializer(), new StringSerializer());
        in.pipeInput("key", value);
    }

    private static String batch(long id, String insurer, String number) {
        return "{\"id\":%d,\"insurer\":\"%s\",\"number\":\"%s\",\"status\":\"OPEN\"}".formatted(id, insurer, number);
    }

    private static String claim(long id, String insurer, String batch, String patient, String amount) {
        return "{\"id\":%d,\"insurer\":\"%s\",\"batch_number\":\"%s\",\"patient\":\"%s\",\"amount\":\"%s\"}"
                .formatted(id, insurer, batch, patient, amount);
    }

    private static String item(long id, long claimId, String description, String amount) {
        return "{\"id\":%d,\"claim_id\":%d,\"description\":\"%s\",\"amount\":\"%s\"}"
                .formatted(id, claimId, description, amount);
    }

    private static String create(String row) {
        return "{\"before\":null,\"after\":" + row + ",\"op\":\"c\"}";
    }

    private static String read(String row) {
        return "{\"before\":null,\"after\":" + row + ",\"op\":\"r\"}";
    }

    private static String update(String row) {
        return "{\"before\":null,\"after\":" + row + ",\"op\":\"u\"}";
    }

    private static String delete(String row) {
        return "{\"before\":" + row + ",\"after\":null,\"op\":\"d\"}";
    }

    private static long count(String query) throws Exception {
        try (Connection c = target.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery(query)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void sql(PGSimpleDataSource ds, String script) throws Exception {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute(script);
        }
    }

    private static PGSimpleDataSource dataSource(String database) {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setServerNames(new String[]{PG.getHost()});
        ds.setPortNumbers(new int[]{PG.getFirstMappedPort()});
        ds.setDatabaseName(database);
        ds.setUser(PG.getUsername());
        ds.setPassword(PG.getPassword());
        return ds;
    }
}
