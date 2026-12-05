package lab;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test unitaire : MockProducer à la place de Kafka, fausse horloge à la place de Thread.sleep. */
class RetryingHandlerTest {

    private final MockProducer<String, String> dlt =
            new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
    private final List<Long> sleeps = new ArrayList<>();
    private final Sleeper fakeSleeper = d -> sleeps.add(d.toMillis());
    private final RetryPolicy policy = new RetryPolicy(4, Duration.ofMillis(100), 2.0, Duration.ofSeconds(1));
    private final ConsumerRecord<String, String> record =
            new ConsumerRecord<>("payments", 0, 42L, "P-1", "{\"amount\":2500}");

    private RetryingHandler handlerWith(RecordHandler business) {
        return new RetryingHandler(business, policy, dlt, "payments.DLT", fakeSleeper);
    }

    private static String header(ProducerRecord<String, String> r, String name) {
        return new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    @Test
    void success_on_first_attempt_no_wait_no_dlt() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        var outcome = handlerWith(r -> calls.incrementAndGet()).handle(record);

        assertEquals(RetryingHandler.Outcome.PROCESSED, outcome);
        assertEquals(1, calls.get());
        assertTrue(sleeps.isEmpty());
        assertTrue(dlt.history().isEmpty());
    }

    @Test
    void transient_error_twice_then_success() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        var outcome = handlerWith(r -> {
            if (calls.incrementAndGet() <= 2) {
                throw new TransientException("service de fraude indisponible");
            }
        }).handle(record);

        assertEquals(RetryingHandler.Outcome.PROCESSED, outcome);
        assertEquals(3, calls.get());
        assertEquals(List.of(100L, 200L), sleeps);
        assertTrue(dlt.history().isEmpty());
        LabResults.record("RetryingHandlerTest", "transient x2", "3 appels, attentes " + sleeps);
    }

    @Test
    void transient_error_forever_goes_to_dlt_after_max_attempts() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        var outcome = handlerWith(r -> {
            calls.incrementAndGet();
            throw new TransientException("timeout");
        }).handle(record);

        assertEquals(RetryingHandler.Outcome.SENT_TO_DLT, outcome);
        assertEquals(4, calls.get());
        assertEquals(List.of(100L, 200L, 400L), sleeps);
        assertEquals(1, dlt.history().size());
        ProducerRecord<String, String> sent = dlt.history().get(0);
        assertEquals("payments.DLT", sent.topic());
        assertEquals("P-1", sent.key());
        assertEquals("4", header(sent, "x-attempts"));
        assertEquals("42", header(sent, "x-original-offset"));
        LabResults.record("RetryingHandlerTest", "transient forever",
                "4 appels, attentes " + sleeps + ", DLT x-attempts=4");
    }

    @Test
    void permanent_error_goes_to_dlt_immediately() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        var outcome = handlerWith(r -> {
            calls.incrementAndGet();
            throw new IllegalArgumentException("montant négatif");
        }).handle(record);

        assertEquals(RetryingHandler.Outcome.SENT_TO_DLT, outcome);
        assertEquals(1, calls.get());
        assertTrue(sleeps.isEmpty());
        assertEquals("IllegalArgumentException: montant négatif", header(dlt.history().get(0), "x-exception"));
        LabResults.record("RetryingHandlerTest", "permanent", "1 appel, 0 attente, DLT direct");
    }
}
