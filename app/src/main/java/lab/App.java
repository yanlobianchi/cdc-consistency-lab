package lab;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.postgresql.ds.PGSimpleDataSource;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Entry point.
 * <ul>
 *   <li>{@code stream} (default): runs the Kafka Streams anti-corruption layer.</li>
 *   <li>{@code reconcile}: one reconciliation pass (run it on a schedule, e.g. a Kubernetes CronJob).</li>
 * </ul>
 * Configuration comes from environment variables (see README).
 */
public final class App {

    private App() {
    }

    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "stream";
        PGSimpleDataSource target = dataSource(env("TARGET_JDBC_URL", "jdbc:postgresql://localhost:5433/target"));

        if ("reconcile".equals(mode)) {
            Duration timeout = Duration.ofSeconds(Long.parseLong(env("PENDING_TIMEOUT_SECONDS", "60")));
            Reconciler.Report report = new Reconciler(target, legacyByTenant(), timeout).run();
            System.out.printf("missing claims: %s%nmissing batches: %s%nsignals sent: %d%n",
                    report.missingClaims(), report.missingBatches().keySet(), report.signals());
            return;
        }

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "cdc-consistency-lab");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, env("KAFKA_BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, Integer.parseInt(env("STREAM_THREADS", "2")));
        props.put(StreamsConfig.consumerPrefix("auto.offset.reset"), "earliest");
        props.put(StreamsConfig.consumerPrefix("metadata.max.age.ms"), 5000);

        KafkaStreams streams = new KafkaStreams(Topology.build(new TargetRepository(target)), props);
        CountDownLatch done = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(10));
            done.countDown();
        }));
        streams.start();
        done.await();
    }

    /** LEGACY_JDBC_URLS="tenant_a=jdbc:postgresql://...,tenant_b=jdbc:postgresql://..." */
    private static Map<String, javax.sql.DataSource> legacyByTenant() {
        Map<String, javax.sql.DataSource> result = new LinkedHashMap<>();
        for (String entry : env("LEGACY_JDBC_URLS",
                "tenant_a=jdbc:postgresql://localhost:5432/legacy_a,tenant_b=jdbc:postgresql://localhost:5432/legacy_b")
                .split(",")) {
            String[] kv = entry.split("=", 2);
            result.put(kv[0].trim(), dataSource(kv[1].trim()));
        }
        return result;
    }

    private static PGSimpleDataSource dataSource(String url) {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setUrl(url);
        ds.setUser(env("DB_USER", "postgres"));
        ds.setPassword(env("DB_PASSWORD", "postgres"));
        return ds;
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
