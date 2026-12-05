package lab;

/** Erreur passagère (service indisponible, timeout réseau) : on peut réessayer. */
public class TransientException extends RuntimeException {

    public TransientException(String message) {
        super(message);
    }
}
