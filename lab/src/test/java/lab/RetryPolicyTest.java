package lab;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RetryPolicyTest {

    private final RetryPolicy policy = new RetryPolicy(6, Duration.ofMillis(100), 2.0, Duration.ofSeconds(1));

    @Test
    void backoff_doubles_then_is_capped() {
        assertEquals(100, policy.backoffAfter(1).toMillis());
        assertEquals(200, policy.backoffAfter(2).toMillis());
        assertEquals(400, policy.backoffAfter(3).toMillis());
        assertEquals(800, policy.backoffAfter(4).toMillis());
        assertEquals(1000, policy.backoffAfter(5).toMillis()); // plafond
        assertEquals(1000, policy.backoffAfter(9).toMillis());
        LabResults.record("RetryPolicyTest", "backoffs", "100,200,400,800,1000,1000");
    }

    @Test
    void at_least_one_attempt() {
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(0, Duration.ZERO, 2.0, Duration.ZERO));
    }
}
