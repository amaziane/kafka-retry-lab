package lab;

import java.time.Duration;

/** Attente injectable : Thread.sleep en production, une fausse horloge en test unitaire. */
@FunctionalInterface
public interface Sleeper {

    Sleeper REAL = d -> Thread.sleep(d.toMillis());

    void sleep(Duration duration) throws InterruptedException;
}
