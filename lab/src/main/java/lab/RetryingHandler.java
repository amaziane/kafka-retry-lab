package lab;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/**
 * Retry côté consommateur.
 * Erreur passagère : on réessaie avec attente exponentielle.
 * Erreur définitive, ou essais épuisés : le message part dans la DLT (dead letter topic).
 */
public final class RetryingHandler {

    public enum Outcome { PROCESSED, SENT_TO_DLT }

    private final RecordHandler handler;
    private final RetryPolicy policy;
    private final Producer<String, String> dltProducer;
    private final String dltTopic;
    private final Sleeper sleeper;

    public RetryingHandler(RecordHandler handler, RetryPolicy policy,
                           Producer<String, String> dltProducer, String dltTopic, Sleeper sleeper) {
        this.handler = handler;
        this.policy = policy;
        this.dltProducer = dltProducer;
        this.dltTopic = dltTopic;
        this.sleeper = sleeper;
    }

    public Outcome handle(ConsumerRecord<String, String> record) throws Exception {
        for (int attempt = 1; ; attempt++) {
            try {
                handler.handle(record);
                return Outcome.PROCESSED;
            } catch (TransientException e) {
                if (attempt >= policy.maxAttempts()) {
                    sendToDlt(record, e, attempt);
                    return Outcome.SENT_TO_DLT;
                }
                sleeper.sleep(policy.backoffAfter(attempt));
            } catch (Exception e) {
                // erreur définitive : réessayer ne servirait à rien
                sendToDlt(record, e, attempt);
                return Outcome.SENT_TO_DLT;
            }
        }
    }

    private void sendToDlt(ConsumerRecord<String, String> record, Exception error, int attempts) throws Exception {
        ProducerRecord<String, String> dlt = new ProducerRecord<>(dltTopic, record.key(), record.value());
        dlt.headers()
                .add("x-original-topic", bytes(record.topic()))
                .add("x-original-offset", bytes(String.valueOf(record.offset())))
                .add("x-exception", bytes(error.getClass().getSimpleName() + ": " + error.getMessage()))
                .add("x-attempts", bytes(String.valueOf(attempts)));
        // envoi synchrone : l'offset ne sera commité qu'une fois le message à l'abri
        dltProducer.send(dlt).get();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
