package br.com.eurekacode.kafkalab.producer;

import static org.assertj.core.api.Assertions.assertThat;

import br.com.eurekacode.kafkalab.domain.OutboxMessage;
import br.com.eurekacode.kafkalab.domain.OutboxRepository;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.producer.service.OutboxWriteService;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Claim SKIP LOCKED: batch 1 não devolve a mesma linha enquanto o lease está vivo.
 */
@SpringBootTest(properties = {
		"compra.outbox.poll-interval-ms=60000",
		"compra.outbox.claim-lease=5m",
		"compra.outbox.instance-id=it-claim-a"
})
@EmbeddedKafka(partitions = 1, topics = {
		"compra.criada", "compra.cancelada", "compra.dlq",
		"compra.topic.criada", "compra.topic.cancelada", "compra.fanout"
})
@Testcontainers(disabledWithoutDocker = true)
class OutboxClaimTest {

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
	private OutboxWriteService outboxWriteService;

	@Autowired
	private OutboxRepository outboxRepository;

	@Test
	void claimMarcaClaimedByESegundoClaimPegaOutraLinha() {
		String key1 = "it-claim-" + UUID.randomUUID();
		String key2 = "it-claim-" + UUID.randomUUID();
		outboxWriteService.aceitarNaMesmaTx(
				new CompraRequest(key1, "SKU-C1", 1, "cli"), "corr-c1", "compra.criada");
		outboxWriteService.aceitarNaMesmaTx(
				new CompraRequest(key2, "SKU-C2", 1, "cli"), "corr-c2", "compra.criada");

		List<OutboxMessage> first = outboxWriteService.claimPendentes(1);
		assertThat(first).hasSize(1);
		assertThat(first.getFirst().getClaimedBy()).isEqualTo("it-claim-a");
		assertThat(first.getFirst().getClaimedAt()).isNotNull();
		assertThat(first.getFirst().getStatus()).isEqualTo(OutboxStatus.PENDING);

		List<OutboxMessage> second = outboxWriteService.claimPendentes(1);
		assertThat(second).hasSize(1);
		assertThat(second.getFirst().getId()).isNotEqualTo(first.getFirst().getId());

		List<OutboxMessage> empty = outboxWriteService.claimPendentes(5);
		assertThat(empty).isEmpty();

		assertThat(outboxRepository.countByStatus(OutboxStatus.PENDING)).isEqualTo(2);
	}
}
