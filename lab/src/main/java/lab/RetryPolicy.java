package lab;

import java.time.Duration;

/**
 * Politique de retry côté consommateur : nombre d'essais et attente exponentielle plafonnée.
 * Même formule que KIP-580, sans le hasard (jitter) pour garder des tests déterministes.
 */
public record RetryPolicy(int maxAttempts, Duration initialBackoff, double multiplier, Duration maxBackoff) {

    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts doit valoir au moins 1");
        }
    }

    /** Attente après le n-ième échec (n commence à 1). */
    public Duration backoffAfter(int failure) {
        double millis = initialBackoff.toMillis() * Math.pow(multiplier, failure - 1);
        return Duration.ofMillis((long) Math.min(millis, maxBackoff.toMillis()));
    }
}
