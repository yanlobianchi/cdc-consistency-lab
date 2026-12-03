package lab;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;

import java.util.regex.Pattern;

/**
 * Kafka Streams topology acting as the anti-corruption layer between the legacy model and the
 * target model. It subscribes to every tenant's Debezium topics and applies each change event
 * through {@link TargetRepository}.
 */
public final class Topology {

    /** Topics look like {@code tenant_a.public.claim}. */
    public static final Pattern SOURCE_TOPICS =
            Pattern.compile("tenant_[a-z0-9]+\\.public\\.(batch|claim|claim_item)");

    private Topology() {
    }

    public static org.apache.kafka.streams.Topology build(TargetRepository repository) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(SOURCE_TOPICS, Consumed.with(Serdes.String(), Serdes.String()))
                .process(() -> new ApplyProcessor(repository));
        return builder.build();
    }

    static final class ApplyProcessor implements Processor<String, String, Void, Void> {
        private final TargetRepository repository;
        private ProcessorContext<Void, Void> context;

        ApplyProcessor(TargetRepository repository) {
            this.repository = repository;
        }

        @Override
        public void init(ProcessorContext<Void, Void> context) {
            this.context = context;
        }

        @Override
        public void process(Record<String, String> record) {
            String topic = context.recordMetadata().map(m -> m.topic()).orElseThrow();
            ChangeEvent event = ChangeEvent.parse(topic, record.value());
            if (event != null) {
                repository.apply(event);
            }
        }
    }
}
