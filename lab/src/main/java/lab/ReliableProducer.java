package lab;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/** Configuration d'un producteur fiable, avec chaque réglage de retry écrit en clair. */
public final class ReliableProducer {

    private ReliableProducer() {
    }

    public static Properties config(String bootstrapServers) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // 1. Pas de doublon ni de désordre pendant les retries
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");

        // 2. On ne limite pas le nombre d'essais, on limite le TEMPS total
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000"); // budget total d'un envoi
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");   // attente d'une réponse
        p.put(ProducerConfig.LINGER_MS_CONFIG, "5");

        // 3. Attente entre deux essais : 100 ms, puis exponentielle jusqu'à 1 s
        p.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "100");
        p.put(ProducerConfig.RETRY_BACKOFF_MAX_MS_CONFIG, "1000");

        // 4. Temps maximal où send() peut bloquer (métadonnées, buffer plein)
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "60000");
        return p;
    }
}
