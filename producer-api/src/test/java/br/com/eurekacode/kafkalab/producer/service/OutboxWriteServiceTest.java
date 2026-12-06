package br.com.eurekacode.kafkalab.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.kafkalab.domain.Compra;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.domain.OutboxMessage;
import br.com.eurekacode.kafkalab.domain.OutboxRepository;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.json.JsonMapper;

@ExtendWith(MockitoExtension.class)
class OutboxWriteServiceTest {

	@Mock
	private CompraPersistenceService compraPersistenceService;

	@Mock
	private OutboxRepository outboxRepository;

	private OutboxWriteService service;

	@BeforeEach
	void setUp() {
		service = new OutboxWriteService(
				compraPersistenceService,
				outboxRepository,
				JsonMapper.builder().build(),
				"inst-1",
				Duration.ofSeconds(30));
	}

	@Test
	void aceitarNaMesmaTxGravaOutboxPending() {
		CompraRequest req = new CompraRequest("k1", "SKU", 1, "cli");
		when(compraPersistenceService.registrarRecebida(req, "corr")).thenReturn(new Compra());
		when(outboxRepository.findByIdempotencyKey("k1")).thenReturn(Optional.empty());
		when(outboxRepository.save(any(OutboxMessage.class))).thenAnswer(inv -> inv.getArgument(0));

		service.aceitarNaMesmaTx(req, "corr", "compra.criada");

		ArgumentCaptor<OutboxMessage> captor = ArgumentCaptor.forClass(OutboxMessage.class);
		verify(outboxRepository).save(captor.capture());
		assertThat(captor.getValue().getStatus()).isEqualTo(OutboxStatus.PENDING);
		assertThat(captor.getValue().getTopic()).isEqualTo("compra.criada");
		assertThat(captor.getValue().getPayload()).contains("SKU");
	}

	@Test
	void claimPendentesPreencheClaim() {
		OutboxMessage msg = new OutboxMessage();
		msg.setIdempotencyKey("k2");
		msg.setStatus(OutboxStatus.PENDING);
		when(outboxRepository.lockNextPending(any(Instant.class), org.mockito.ArgumentMatchers.eq(10)))
				.thenReturn(List.of(msg));

		List<OutboxMessage> claimed = service.claimPendentes(10);
		assertThat(claimed).hasSize(1);
		assertThat(claimed.getFirst().getClaimedBy()).isEqualTo("inst-1");
		assertThat(claimed.getFirst().getClaimedAt()).isNotNull();
	}

	@Test
	void marcarEnviadaLimpaClaim() {
		OutboxMessage msg = new OutboxMessage();
		msg.setStatus(OutboxStatus.PENDING);
		msg.setClaimedBy("inst-1");
		msg.setClaimedAt(Instant.now());
		when(outboxRepository.findById(9L)).thenReturn(Optional.of(msg));

		service.marcarEnviada(9L);
		assertThat(msg.getStatus()).isEqualTo(OutboxStatus.SENT);
		assertThat(msg.getSentAt()).isNotNull();
		assertThat(msg.getClaimedBy()).isNull();
	}
}
