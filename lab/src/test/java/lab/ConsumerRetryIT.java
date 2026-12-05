package lab;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.fail;

/** Tests d'intégration consommateur : retry applicatif, DLT, commit et max.poll.interval.ms. */
class ConsumerRetryIT {

    static String bootstrap;

    @BeforeAll
    static void startBroker() {
        bootstrap = KafkaBroker.start();
    }

    static Properties consumerConfig(String group) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // on commite nous-mêmes, après traitement
        return p;
    }

    static void produce(String topic, String... keys) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(ReliableProducer.config(bootstrap))) {
            for (String key : keys) {
                producer.send(new ProducerRecord<>(topic, key, "{\"payment\":\"" + key + "\"}")).get(30, TimeUnit.SECONDS);
            }
        }
    }

    static String header(ConsumerRecord<String, String> r, String name) {
        return new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    @Test
    void transient_errors_are_retried_and_poison_messages_go_to_dlt() throws Exception {
        KafkaBroker.createTopic("payments", Map.of());
        KafkaBroker.createTopic("payments.DLT", Map.of());
        produce("payments", "ok", "flaky", "poison", "down");

        Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
        List<String> processed = new CopyOnWriteArrayList<>();
        RecordHandler business = r -> {
            int n = calls.computeIfAbsent(r.key(), k -> new AtomicInteger()).incrementAndGet();
            switch (r.key()) {
                case "flaky" -> { if (n <= 2) throw new TransientException("service de fraude indisponible"); }
                case "down" -> throw new TransientException("service de fraude indisponible");
                case "poison" -> throw new IllegalArgumentException("montant négatif");
                default -> { }
            }
            processed.add(r.key());
        };
        RetryPolicy policy = new RetryPolicy(4, Duration.ofMillis(100), 2.0, Duration.ofSeconds(1));

        long start = System.nanoTime();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerConfig("payments-service"));
             KafkaProducer<String, String> dltProducer = new KafkaProducer<>(ReliableProducer.config(bootstrap))) {
            consumer.subscribe(List.of("payments"));
            RetryingConsumerLoop loop = new RetryingConsumerLoop(consumer,
                    new RetryingHandler(business, policy, dltProducer, "payments.DLT", Sleeper.REAL));

            int read = 0;
            long deadline = System.currentTimeMillis() + 60_000;
            while (read < 4 && System.currentTimeMillis() < deadline) {
                read += loop.pollOnce(Duration.ofMillis(500));
            }
            assertEquals(4, read);

            OffsetAndMetadata committed = consumer.committed(Set.of(new TopicPartition("payments", 0)))
                    .get(new TopicPartition("payments", 0));
            assertEquals(4, committed.offset());
            LabResults.record("ConsumerRetryIT", "committed.offset", committed.offset());
        }
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertEquals(List.of("ok", "flaky"), processed);
        assertEquals(1, calls.get("ok").get());
        assertEquals(3, calls.get("flaky").get());
        assertEquals(1, calls.get("poison").get());
        assertEquals(4, calls.get("down").get());

        List<ConsumerRecord<String, String>> dlt = new ArrayList<>();
        try (KafkaConsumer<String, String> reader = new KafkaConsumer<>(consumerConfig("dlt-reader"))) {
            reader.subscribe(List.of("payments.DLT"));
            long deadline = System.currentTimeMillis() + 30_000;
            while (dlt.size() < 2 && System.currentTimeMillis() < deadline) {
                reader.poll(Duration.ofMillis(500)).forEach(dlt::add);
            }
        }
        assertEquals(2, dlt.size());
        assertEquals("poison", dlt.get(0).key());
        assertEquals("1", header(dlt.get(0), "x-attempts"));
        assertEquals("down", dlt.get(1).key());
        assertEquals("4", header(dlt.get(1), "x-attempts"));

        LabResults.record("ConsumerRetryIT", "calls", calls);
        LabResults.record("ConsumerRetryIT", "processed", processed);
        LabResults.record("ConsumerRetryIT", "dlt", dlt.get(0).key() + "(x-attempts=" + header(dlt.get(0), "x-attempts")
                + ", " + header(dlt.get(0), "x-exception") + "), " + dlt.get(1).key() + "(x-attempts="
                + header(dlt.get(1), "x-attempts") + ")");
        LabResults.record("ConsumerRetryIT", "total_ms", ms);
    }

    /**
     * Traitement plus long que max.poll.interval.ms : le consommateur est exclu du groupe,
     * son commit échoue et le message est relu (doublon).
     */
    @Test
    void processing_longer_than_max_poll_interval_loses_the_commit() throws Exception {
        KafkaBroker.createTopic("slow-payments", Map.of());
        produce("slow-payments", "P-slow");

        Properties p = consumerConfig("slow-service");
        p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "3000");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(List.of("slow-payments"));
            ConsumerRecord<String, String> first = pollOne(consumer);
            assertNotNull(first);

            Thread.sleep(6_000); // traitement trop long : 6 s > 3 s

            Exception commitError = null;
            try {
                consumer.commitSync();
            } catch (KafkaException e) {
                commitError = e;
            }
            assertNotNull(commitError, "le commit aurait dû échouer");
            LabResults.record("ConsumerRetryIT", "maxpoll.commit.error", commitError.getClass().getName());
            LabResults.record("ConsumerRetryIT", "maxpoll.is.CommitFailedException", commitError instanceof CommitFailedException);

            ConsumerRecord<String, String> again = pollOne(consumer);
            assertNotNull(again, "le message doit être relu");
            assertEquals(first.offset(), again.offset());
            LabResults.record("ConsumerRetryIT", "maxpoll.redelivered.offset", again.offset());
        }
    }

    private static ConsumerRecord<String, String> pollOne(KafkaConsumer<String, String> consumer) {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            if (!records.isEmpty()) {
                return records.iterator().next();
            }
        }
        fail("aucun message reçu");
        return null;
    }
}
