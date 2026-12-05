package lab;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.kafka.KafkaContainer;

import java.util.List;
import java.util.Map;

/** Un vrai broker Kafka (KRaft, un seul nœud) dans Docker, partagé par les tests d'intégration. */
final class KafkaBroker {

    static final KafkaContainer KAFKA = new KafkaContainer(System.getProperty("kafka.image", "apache/kafka:4.2.0"));

    private KafkaBroker() {
    }

    static synchronized String start() {
        if (!KAFKA.isRunning()) {
            KAFKA.start();
            LabResults.record("KafkaBroker", "image", KAFKA.getDockerImageName());
        }
        return KAFKA.getBootstrapServers();
    }

    static void createTopic(String name, Map<String, String> configs) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, start()))) {
            admin.createTopics(List.of(new NewTopic(name, 1, (short) 1).configs(configs))).all().get();
        }
    }

    static void pause() {
        KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
    }

    static void unpause() {
        KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
    }
}
