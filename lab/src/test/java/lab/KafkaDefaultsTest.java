package lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Vérifie, dans le jar kafka-clients lui-même, les valeurs par défaut citées dans l'article. */
class KafkaDefaultsTest {

    /** Version de kafka-clients, lue dans le jar lui-même. */
    private static String kafkaClientsVersion() throws Exception {
        Properties p = new Properties();
        try (InputStream in = ProducerConfig.class.getResourceAsStream("/kafka/kafka-version.properties")) {
            if (in != null) {
                p.load(in);
            }
        }
        return p.getProperty("version", "inconnue");
    }

    private static long num(Map<String, Object> defaults, String key) {
        return ((Number) defaults.get(key)).longValue();
    }

    @Test
    void producer_defaults() throws Exception {
        Map<String, Object> d = ProducerConfig.configDef().defaultValues();
        LabResults.record("KafkaDefaultsTest", "kafka-clients", kafkaClientsVersion());

        assertEquals(Integer.MAX_VALUE, num(d, ProducerConfig.RETRIES_CONFIG));
        assertEquals(120_000, num(d, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
        assertEquals(30_000, num(d, ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG));
        assertEquals(100, num(d, ProducerConfig.RETRY_BACKOFF_MS_CONFIG));
        assertEquals(1_000, num(d, ProducerConfig.RETRY_BACKOFF_MAX_MS_CONFIG));
        assertEquals(60_000, num(d, ProducerConfig.MAX_BLOCK_MS_CONFIG));
        assertEquals(5, num(d, ProducerConfig.LINGER_MS_CONFIG));
        assertEquals(5, num(d, ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION));
        assertEquals("all", d.get(ProducerConfig.ACKS_CONFIG));
        assertEquals(true, d.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));

        for (String k : new String[]{"retries", "delivery.timeout.ms", "request.timeout.ms", "retry.backoff.ms",
                "retry.backoff.max.ms", "max.block.ms", "linger.ms", "max.in.flight.requests.per.connection",
                "acks", "enable.idempotence"}) {
            LabResults.record("KafkaDefaultsTest", "producer." + k, d.get(k));
        }
    }

    @Test
    void consumer_defaults() {
        Map<String, Object> d = ConsumerConfig.configDef().defaultValues();

        assertEquals(300_000, num(d, ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG));
        assertEquals(45_000, num(d, ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG));
        assertEquals(3_000, num(d, ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG));
        assertEquals(60_000, num(d, ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG));
        assertEquals(30_000, num(d, ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG));
        assertEquals(500, num(d, ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
        assertEquals(true, d.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
        assertEquals("classic", String.valueOf(d.get(ConsumerConfig.GROUP_PROTOCOL_CONFIG)).toLowerCase());

        for (String k : new String[]{"max.poll.interval.ms", "session.timeout.ms", "heartbeat.interval.ms",
                "default.api.timeout.ms", "request.timeout.ms", "max.poll.records", "enable.auto.commit",
                "group.protocol"}) {
            LabResults.record("KafkaDefaultsTest", "consumer." + k, d.get(k));
        }
    }
}
