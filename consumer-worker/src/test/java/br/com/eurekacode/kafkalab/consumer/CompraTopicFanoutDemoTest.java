package br.com.eurekacode.kafkalab.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import br.com.eurekacode.kafkalab.consumer.service.DemoEventCounter;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {
		"compra.criada", "compra.cancelada", "compra.dlq",
		"compra.topic.criada", "compra.topic.cancelada", "compra.fanout"
})
@Testcontainers(disabledWithoutDocker = true)
class CompraTopicFanoutDemoTest {

	@Container
	@ServiceConnection(name = "redis")
	static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
			.withExposedPorts(6379);

	@Container
	@ServiceConnection
	static PostgreSQLContainer postgres = new PostgreSQLContainer(
			DockerImageName.parse("postgres:16-alpine"));

	@DynamicPropertySource
	static void kafkaProps(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
	}

	@Autowired
	private KafkaTemplate<String, CompraEvent> kafkaTemplate;

	@Autowired
	private DemoEventCounter demoEventCounter;

	@Test
	void topicCriadaChegaNoEspecialistaENoAudit() {
		String key = "it-topic-criada-" + UUID.randomUUID();
		int criadaAntes = demoEventCounter.getTopicCriada();
		int auditAntes = demoEventCounter.getTopicAudit();

		kafkaTemplate.send(
				KafkaTopics.TOPIC_CRIADA,
				key,
				new CompraEvent(key, "SKU-TOPIC-1", 1, "cli-it", "corr-topic-criada"));

		await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
			assertThat(demoEventCounter.getTopicCriada()).isEqualTo(criadaAntes + 1);
			assertThat(demoEventCounter.getTopicAudit()).isEqualTo(auditAntes + 1);
		});
	}

	@Test
	void topicCanceladaChegaNoEspecialista() {
		String key = "it-topic-cancelada-" + UUID.randomUUID();
		int canceladaAntes = demoEventCounter.getTopicCancelada();

		kafkaTemplate.send(
				KafkaTopics.TOPIC_CANCELADA,
				key,
				new CompraEvent(key, "SKU-TOPIC-2", 1, "cli-it", "corr-topic-cancelada"));

		await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
				assertThat(demoEventCounter.getTopicCancelada()).isEqualTo(canceladaAntes + 1));
	}

	@Test
	void fanoutChegaEmEmailESms() {
		String key = "it-fanout-" + UUID.randomUUID();
		int emailAntes = demoEventCounter.getFanoutEmail();
		int smsAntes = demoEventCounter.getFanoutSms();

		kafkaTemplate.send(
				KafkaTopics.FANOUT,
				key,
				new CompraEvent(key, "SKU-FANOUT", 1, "cli-it", "corr-fanout"));

		await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
			assertThat(demoEventCounter.getFanoutEmail()).isEqualTo(emailAntes + 1);
			assertThat(demoEventCounter.getFanoutSms()).isEqualTo(smsAntes + 1);
		});
	}
}
