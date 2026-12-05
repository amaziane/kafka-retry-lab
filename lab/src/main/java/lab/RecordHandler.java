package lab;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Traitement métier d'un message. */
@FunctionalInterface
public interface RecordHandler {

    void handle(ConsumerRecord<String, String> record) throws Exception;
}
