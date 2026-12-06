package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.domain.OutboxMessage;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.metrics.MensageriaCounters;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Claim PENDING (SKIP LOCKED) → publica no Kafka → marca SENT.
 * Crash pós-publish: lease expira e outro publisher pode republicar; consumer absorve.
 */
@Component
public class OutboxPublisher {

	private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

	private final OutboxWriteService outboxWriteService;
	private final KafkaTemplate<String, CompraEvent> kafkaTemplate;
	private final JsonMapper jsonMapper;
	private final MensageriaCounters mensageriaCounters;
	private final int batchSize;

	public OutboxPublisher(
			OutboxWriteService outboxWriteService,
			KafkaTemplate<String, CompraEvent> kafkaTemplate,
			JsonMapper jsonMapper,
			MensageriaCounters mensageriaCounters,
			@Value("${compra.outbox.batch-size:50}") int batchSize) {
		this.outboxWriteService = outboxWriteService;
		this.kafkaTemplate = kafkaTemplate;
		this.jsonMapper = jsonMapper;
		this.mensageriaCounters = mensageriaCounters;
		this.batchSize = batchSize;
	}

	@Scheduled(fixedDelayString = "${compra.outbox.poll-interval-ms:1000}")
	public void publicarPendentes() {
		List<OutboxMessage> claimed = outboxWriteService.claimPendentes(batchSize);
		for (OutboxMessage message : claimed) {
			publicarUma(message);
		}
	}

	void publicarUma(OutboxMessage message) {
		CompraRequest compra = fromJson(message.getPayload());
		String correlationId = CorrelationSupport.resolveOrCreate(message.getCorrelationId());
		String key = message.getIdempotencyKey();

		CompraEvent event = new CompraEvent(
				compra.idempotencyKey(),
				compra.produtoId(),
				compra.quantidade(),
				compra.clienteId(),
				correlationId);

		ProducerRecord<String, CompraEvent> record =
				new ProducerRecord<>(message.getTopic(), key, event);
		CorrelationSupport.applyToRecord(record, correlationId);
		kafkaTemplate.send(record);

		outboxWriteService.marcarEnviada(message.getId());
		mensageriaCounters.incrementOutboxPublished();
		log.info(
				"Outbox SENT id={} key={} topic={} claimedBy={}",
				message.getId(),
				key,
				message.getTopic(),
				message.getClaimedBy());
	}

	private CompraRequest fromJson(String payload) {
		try {
			return jsonMapper.readValue(payload, CompraRequest.class);
		}
		catch (JacksonException ex) {
			throw new IllegalStateException("Falha ao desserializar payload do outbox", ex);
		}
	}
}
