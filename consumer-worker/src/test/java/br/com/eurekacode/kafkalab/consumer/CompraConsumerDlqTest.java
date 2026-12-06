package br.com.eurekacode.kafkalab.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import br.com.eurekacode.kafkalab.consumer.service.CompraProcessCounter;
import br.com.eurekacode.kafkalab.domain.CompraRepository;
import br.com.eurekacode.kafkalab.domain.CompraStatus;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest(properties = {
		"compra.retry.max-retries=2",
		"compra.retry.initial-interval-ms=50",
		"compra.retry.multiplier=1.0",
		"compra.retry.max-interval-ms=50"
})
@EmbeddedKafka(partitions = 1, topics = {
		"compra.criada", "compra.cancelada", "compra.dlq",
		"compra.topic.criada", "compra.topic.cancelada", "compra.fanout"
})
@Testcontainers(disabledWithoutDocker = true)
class CompraConsumerDlqTest {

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
	private StringRedisTemplate redisTemplate;

	@Autowired
	private CompraProcessCounter compraProcessCounter;

	@Autowired
	private CompraRepository compraRepository;

	@Test
	void falhaControladaMarcaFalhaeVaiParaDlq() {
		String key = "it-dlq-" + UUID.randomUUID();
		CompraEvent event = new CompraEvent(
				key,
				KafkaConstants.PRODUTO_FALHA,
				1,
				"cli-it",
				"corr-dlq");
		int processadosAntes = compraProcessCounter.get();
		int dlqAntes = compraProcessCounter.getDlq();

		kafkaTemplate.send(KafkaTopics.COMPRA_CRIADA, key, event);

		await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
			assertThat(compraProcessCounter.getDlq()).isEqualTo(dlqAntes + 1);
			assertThat(redisTemplate.hasKey(KafkaConstants.REDIS_CONSUMER_PREFIX + key)).isFalse();
			assertThat(compraProcessCounter.get()).isEqualTo(processadosAntes);
			assertThat(compraRepository.findByIdempotencyKey(key))
					.isPresent()
					.get()
					.extracting(c -> c.getStatus())
					.isEqualTo(CompraStatus.FALHA);
		});
	}
}
