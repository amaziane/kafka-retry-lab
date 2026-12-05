package lab;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests d'intégration producteur : vrai broker, vraies pannes, temps mesurés. */
class ProducerTimeoutIT {

    static String bootstrap;

    @BeforeAll
    static void startBroker() {
        bootstrap = KafkaBroker.start();
    }

    static double metric(KafkaProducer<?, ?> producer, String name) {
        for (Map.Entry<MetricName, ? extends Metric> e : producer.metrics().entrySet()) {
            if (e.getKey().name().equals(name) && e.getKey().group().equals("producer-metrics")) {
                return ((Number) e.getValue().metricValue()).doubleValue();
            }
        }
        return Double.NaN;
    }

    /** Aucun broker joignable : send() bloque max.block.ms en attendant les métadonnées. */
    @Test
    void no_broker_send_blocks_for_max_block_ms() {
        Properties p = ReliableProducer.config("localhost:1");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "2000");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            long start = System.nanoTime();
            Throwable error;
            try {
                Future<RecordMetadata> f = producer.send(new ProducerRecord<>("payments", "P-1", "x"));
                error = assertThrows(ExecutionException.class, () -> f.get(30, TimeUnit.SECONDS)).getCause();
            } catch (Exception thrownBySend) {
                error = thrownBySend;
            }
            long sendMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertInstanceOf(TimeoutException.class, error);
            assertTrue(sendMs >= 1_800 && sendMs < 10_000, "durée mesurée : " + sendMs);
            LabResults.record("ProducerTimeoutIT", "no_broker.max.block.ms=2000.elapsed_ms", sendMs);
            LabResults.record("ProducerTimeoutIT", "no_broker.error", error.getClass().getName() + ": " + error.getMessage());
        }
    }

    /** Broker figé 8 s, delivery.timeout.ms = 5 s : le producteur abandonne au bout du budget et le signale. */
    @Test
    void broker_frozen_longer_than_delivery_timeout_fails_after_delivery_timeout() throws Exception {
        KafkaBroker.createTopic("payments-timeout", Map.of());
        Properties p = ReliableProducer.config(bootstrap);
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "1500");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "5000");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            producer.send(new ProducerRecord<>("payments-timeout", "warmup", "x")).get(30, TimeUnit.SECONDS);

            KafkaBroker.pause();
            Throwable error;
            long ms;
            double retries;
            try {
                long start = System.nanoTime();
                Future<RecordMetadata> f = producer.send(new ProducerRecord<>("payments-timeout", "P-5", "x"));
                error = assertThrows(ExecutionException.class, () -> f.get(30, TimeUnit.SECONDS)).getCause();
                ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                retries = metric(producer, "record-retry-total");
            } finally {
                KafkaBroker.unpause();
            }

            assertInstanceOf(TimeoutException.class, error);
            assertTrue(ms >= 4_500 && ms < 15_000, "durée mesurée : " + ms);
            LabResults.record("ProducerTimeoutIT", "frozen.delivery.timeout.ms=5000.elapsed_ms", ms);
            LabResults.record("ProducerTimeoutIT", "frozen.record-retry-total", retries);
            LabResults.record("ProducerTimeoutIT", "frozen.error", error.getClass().getName() + ": " + error.getMessage());
        }
    }

    /** Broker figé 4 s pendant l'envoi : les retries automatiques livrent le message sans code applicatif. */
    @Test
    void broker_frozen_4s_message_still_delivered() throws Exception {
        KafkaBroker.createTopic("payments-pause", Map.of());
        Properties p = ReliableProducer.config(bootstrap);
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "1500");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            producer.send(new ProducerRecord<>("payments-pause", "warmup", "x")).get(30, TimeUnit.SECONDS);

            KafkaBroker.pause();
            long start = System.nanoTime();
            Future<RecordMetadata> f;
            try {
                f = producer.send(new ProducerRecord<>("payments-pause", "P-4", "x"));
                Thread.sleep(4_000);
            } finally {
                KafkaBroker.unpause();
            }
            RecordMetadata md = f.get(60, TimeUnit.SECONDS);
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertNotNull(md);
            LabResults.record("ProducerTimeoutIT", "pause4s.delivered_after_ms", ms);
            LabResults.record("ProducerTimeoutIT", "pause4s.record-retry-total", metric(producer, "record-retry-total"));
            LabResults.record("ProducerTimeoutIT", "pause4s.offset", md.offset());
        }
    }
}
