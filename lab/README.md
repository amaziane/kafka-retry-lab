# kafka-retry-lab

Laboratoire de l'article CleanCodeCraft « Retry et timeouts Kafka en Java, simplement ».

- src/main/java/lab : producteur fiable, politique de retry, retry consommateur avec DLT.
- src/test/java/lab/*Test.java : tests unitaires, sans broker (mvn test).
- src/test/java/lab/*IT.java : tests d'intégration contre un vrai broker Kafka dans Docker (mvn verify).

Prérequis : Java 21, Maven, Docker. Lancer : mvn verify, puis python3 scripts/summary.py.

La CI GitHub Actions lance tout avec les dernières versions de kafka-clients et Testcontainers,
puis publie results/summary.md.
