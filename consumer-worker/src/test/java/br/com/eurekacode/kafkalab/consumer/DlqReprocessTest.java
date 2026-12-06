package br.com.eurekacode.kafkalab.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.domain.CompraRepository;
import br.com.eurekacode.kafkalab.domain.CompraStatus;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import java.time.Duration;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Estaciona compra válida na DLT (FALHA + Redis consumer presente) e verifica que o reprocess
 * limpa Redis, marca REPROCESSANDO e conclui PROCESSADA.
 */
@SpringBootTest(properties = {
		"compra.retry.max-retries=1",
		"compra.retry.initial-interval-ms=50",
		"compra.retry.multiplier=1.0",
		"compra.retry.max-interval-ms=50",
		"compra.dlq-ttl=1h"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = {
		"compra.criada", "compra.cancelada", "compra.dlq",
		"compra.topic.criada", "compra.topic.cancelada", "compra.fanout"
})
@Testcontainers(disabledWithoutDocker = true)
class DlqReprocessTest {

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
	private MockMvc mockMvc;

	@Autowired
	private KafkaTemplate<String, CompraEvent> kafkaTemplate;

	@Autowired
	private CompraPersistenceService compraPersistenceService;

	@Autowired
	private CompraRepository compraRepository;

	@Autowired
	private IdempotencyStore<Boolean> consumerIdempotencyStore;

	@Test
	void reprocessaMensagemDaDltLimpaRedisEPersisteProcessada() throws Exception {
		String key = "it-dlq-reprocess-" + UUID.randomUUID();
		CompraRequest compra = new CompraRequest(key, "SKU-REPROCESS", 2, "cli-reprocess");
		CompraEvent event = new CompraEvent(key, "SKU-REPROCESS", 2, "cli-reprocess", "corr-dlq-reprocess");

		compraPersistenceService.marcarFalhada(compra, "corr-dlq-reprocess");
		consumerIdempotencyStore.putIfAbsent(key, Boolean.TRUE);

		ProducerRecord<String, CompraEvent> record =
				new ProducerRecord<>(KafkaTopics.COMPRA_DLQ, key, event);
		CorrelationSupport.applyToRecord(record, "corr-dlq-reprocess");
		kafkaTemplate.send(record).get();

		mockMvc.perform(post("/admin/dlq/reprocess").param("max", "5"))
				.andExpect(status().isUnauthorized());

		mockMvc.perform(post("/admin/dlq/reprocess")
						.param("max", "5")
						.with(httpBasic("lab", "lab")))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.reprocessed").value(1))
				.andExpect(jsonPath("$.idempotencyKeys[0]").value(key));

		await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
			assertThat(compraRepository.findByIdempotencyKey(key))
					.isPresent()
					.get()
					.extracting(c -> c.getStatus())
					.isEqualTo(CompraStatus.PROCESSADA);
			assertThat(consumerIdempotencyStore.alreadyExists(key)).isTrue();
		});
	}
}
