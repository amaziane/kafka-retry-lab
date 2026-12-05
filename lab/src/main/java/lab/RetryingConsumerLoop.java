package lab;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;

import java.time.Duration;

/** Boucle poll → traitement avec retry → commit, un lot à la fois. */
public final class RetryingConsumerLoop {

    private final Consumer<String, String> consumer;
    private final RetryingHandler handler;

    public RetryingConsumerLoop(Consumer<String, String> consumer, RetryingHandler handler) {
        this.consumer = consumer;
        this.handler = handler;
    }

    /** Lit un lot, traite chaque message, puis commite. Renvoie le nombre de messages lus. */
    public int pollOnce(Duration timeout) throws Exception {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        for (ConsumerRecord<String, String> record : records) {
            handler.handle(record);
        }
        if (!records.isEmpty()) {
            // commit après traitement : at-least-once
            consumer.commitSync();
        }
        return records.count();
    }
}
