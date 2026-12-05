package lab;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Le constructeur de KafkaProducer valide la configuration sans contacter de broker :
 * un test unitaire suffit pour prouver ces règles.
 */
class ProducerConfigValidationTest {

    private static Properties base() {
        Properties p = ReliableProducer.config("localhost:1"); // aucun broker n'est contacté
        return p;
    }

    private static ConfigException configErrorOf(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof ConfigException ce) {
                return ce;
            }
        }
        return null;
    }

    @Test
    void delivery_timeout_shorter_than_linger_plus_request_timeout_is_refused() {
        Properties p = base();
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "10000");
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "5");

        Throwable t = assertThrows(Throwable.class, () -> new KafkaProducer<String, String>(p).close());
        ConfigException ce = configErrorOf(t);
        assertNotNull(ce, "une ConfigException est attendue dans la chaîne des causes");
        LabResults.record("ProducerConfigValidationTest", "delivery.timeout.ms=10000,request.timeout.ms=30000",
                t.getClass().getSimpleName() + " / " + ce.getMessage());
    }

    @Test
    void valid_timeouts_are_accepted() {
        assertDoesNotThrow(() -> new KafkaProducer<String, String>(base()).close());
        LabResults.record("ProducerConfigValidationTest", "ReliableProducer.config", "accepted");
    }

    @Test
    void explicit_idempotence_with_acks_1_is_refused() {
        Properties p = base();
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "1");

        Throwable t = assertThrows(Throwable.class, () -> new KafkaProducer<String, String>(p).close());
        ConfigException ce = configErrorOf(t);
        assertNotNull(ce);
        LabResults.record("ProducerConfigValidationTest", "enable.idempotence=true,acks=1", ce.getMessage());
    }

    @Test
    void acks_1_without_explicit_idempotence_is_accepted_silently() {
        Properties p = base();
        p.remove(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG);
        p.put(ProducerConfig.ACKS_CONFIG, "1");

        assertDoesNotThrow(() -> new KafkaProducer<String, String>(p).close());
        LabResults.record("ProducerConfigValidationTest", "acks=1 (idempotence non précisée)",
                "accepted: idempotence désactivée sans erreur");
    }
}
