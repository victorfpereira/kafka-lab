package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.domain.Compra;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.domain.OutboxMessage;
import br.com.eurekacode.kafkalab.domain.OutboxRepository;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Grava {@code compra} (RECEBIDA) + {@code outbox} (PENDING) na mesma transação;
 * claim com {@code FOR UPDATE SKIP LOCKED} antes do publish.
 */
@Service
public class OutboxWriteService {

	private final CompraPersistenceService compraPersistenceService;
	private final OutboxRepository outboxRepository;
	private final JsonMapper jsonMapper;
	private final String instanceId;
	private final Duration claimLease;

	public OutboxWriteService(
			CompraPersistenceService compraPersistenceService,
			OutboxRepository outboxRepository,
			JsonMapper jsonMapper,
			String outboxInstanceId,
			@Value("${compra.outbox.claim-lease:30s}") Duration claimLease) {
		this.compraPersistenceService = compraPersistenceService;
		this.outboxRepository = outboxRepository;
		this.jsonMapper = jsonMapper;
		this.instanceId = outboxInstanceId;
		this.claimLease = claimLease;
	}

	@Transactional
	public Compra aceitarNaMesmaTx(CompraRequest request, String correlationId, String topic) {
		Compra compra = compraPersistenceService.registrarRecebida(request, correlationId);

		if (outboxRepository.findByIdempotencyKey(request.idempotencyKey()).isEmpty()) {
			OutboxMessage outbox = new OutboxMessage();
			outbox.setIdempotencyKey(request.idempotencyKey());
			outbox.setTopic(topic);
			outbox.setPayload(toJson(request));
			outbox.setCorrelationId(correlationId);
			outbox.setStatus(OutboxStatus.PENDING);
			outboxRepository.save(outbox);
		}

		return compra;
	}

	/**
	 * Reserva até {@code batchSize} linhas PENDING (lease stale ou livre) para este instance id.
	 */
	@Transactional
	public List<OutboxMessage> claimPendentes(int batchSize) {
		Instant staleBefore = Instant.now().minus(claimLease);
		List<OutboxMessage> rows = outboxRepository.lockNextPending(staleBefore, batchSize);
		Instant now = Instant.now();
		for (OutboxMessage row : rows) {
			row.setClaimedAt(now);
			row.setClaimedBy(instanceId);
		}
		return rows;
	}

	@Transactional
	public void marcarEnviada(Long outboxId) {
		OutboxMessage managed = outboxRepository.findById(outboxId)
				.orElseThrow(() -> new IllegalStateException("Outbox id=" + outboxId + " sumiu"));
		managed.setStatus(OutboxStatus.SENT);
		managed.setSentAt(Instant.now());
		managed.setClaimedAt(null);
		managed.setClaimedBy(null);
	}

	private String toJson(CompraRequest request) {
		try {
			return jsonMapper.writeValueAsString(request);
		}
		catch (JacksonException ex) {
			throw new IllegalStateException("Falha ao serializar CompraRequest para outbox", ex);
		}
	}
}
