package lab;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** Note une mesure dans target/lab-results.tsv ; la CI en fait un résumé pour l'article. */
public final class LabResults {

    private static final Path FILE = Path.of("target", "lab-results.tsv");

    private LabResults() {
    }

    public static synchronized void record(String test, String key, Object value) {
        String line = test + "\t" + key + "\t" + String.valueOf(value).replace('\n', ' ') + "\n";
        try {
            Files.createDirectories(FILE.getParent());
            Files.writeString(FILE, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        System.out.print("LAB " + line);
    }
}
