package br.com.eurekacode.kafkalab.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import br.com.eurekacode.kafkalab.domain.CompraRepository;
import br.com.eurekacode.kafkalab.domain.CompraStatus;
import br.com.eurekacode.kafkalab.domain.OutboxRepository;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * POST → mesma TX grava compra RECEBIDA + outbox PENDING → scheduler → SENT + msg no tópico.
 */
@SpringBootTest(properties = {
		"compra.outbox.poll-interval-ms=150"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = {
		"compra.criada", "compra.cancelada", "compra.dlq",
		"compra.topic.criada", "compra.topic.cancelada", "compra.fanout"
})
@Testcontainers(disabledWithoutDocker = true)
class OutboxPatternTest {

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
	private CompraRepository compraRepository;

	@Autowired
	private OutboxRepository outboxRepository;

	@Autowired
	private EmbeddedKafkaBroker embeddedKafka;

	@Test
	void postGravaOutboxEPublisherEnviaAoKafka() throws Exception {
		String key = "it-outbox-" + UUID.randomUUID();
		String body = """
				{
				  "idempotencyKey": "%s",
				  "produtoId": "SKU-OUTBOX",
				  "quantidade": 1,
				  "clienteId": "cli-outbox"
				}
				""".formatted(key);

		mockMvc.perform(post("/compras")
						.contentType(MediaType.APPLICATION_JSON)
						.header(KafkaConstants.CORRELATION_HEADER, "corr-outbox")
						.content(body))
				.andExpect(status().isAccepted())
				.andExpect(jsonPath("$.status").value("accepted"));

		assertThat(compraRepository.findByIdempotencyKey(key))
				.isPresent()
				.get()
				.satisfies(c -> {
					assertThat(c.getStatus()).isEqualTo(CompraStatus.RECEBIDA);
					assertThat(c.getCorrelationId()).isEqualTo("corr-outbox");
				});

		assertThat(outboxRepository.findByIdempotencyKey(key))
				.isPresent()
				.get()
				.satisfies(o -> {
					assertThat(o.getStatus()).isIn(OutboxStatus.PENDING, OutboxStatus.SENT);
					assertThat(o.getTopic()).isEqualTo(KafkaTopics.COMPRA_CRIADA);
					assertThat(o.getPayload()).contains("SKU-OUTBOX");
				});

		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
				"it-outbox-assert",
				"true",
				embeddedKafka);
		consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		consumerProps.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "br.com.eurekacode.kafkalab.dto");
		consumerProps.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, CompraEvent.class.getName());
		consumerProps.put(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false);

		try (Consumer<String, CompraEvent> consumer = new DefaultKafkaConsumerFactory<>(
				consumerProps,
				new StringDeserializer(),
				new JacksonJsonDeserializer<>(CompraEvent.class, false)).createConsumer()) {
			embeddedKafka.consumeFromAnEmbeddedTopic(consumer, KafkaTopics.COMPRA_CRIADA);

			await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
				assertThat(outboxRepository.findByIdempotencyKey(key))
						.isPresent()
						.get()
						.extracting(o -> o.getStatus())
						.isEqualTo(OutboxStatus.SENT);
				assertThat(outboxRepository.findByIdempotencyKey(key).orElseThrow().getSentAt()).isNotNull();
			});

			var record = KafkaTestUtils.getSingleRecord(consumer, KafkaTopics.COMPRA_CRIADA, Duration.ofSeconds(5));
			assertThat(record.key()).isEqualTo(key);
			assertThat(record.value().produtoId()).isEqualTo("SKU-OUTBOX");
			assertThat(record.value().correlationId()).isEqualTo("corr-outbox");
		}
	}
}
