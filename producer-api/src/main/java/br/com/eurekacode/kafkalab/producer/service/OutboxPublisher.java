package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.domain.OutboxMessage;
import br.com.eurekacode.kafkalab.domain.OutboxRepository;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.metrics.MensageriaCounters;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Lê outbox PENDING, publica no Kafka e marca SENT.
 * Duplicata em caso de crash pós-publish é absorvida pela idempotência do consumer.
 */
@Component
public class OutboxPublisher {

	private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

	private final OutboxRepository outboxRepository;
	private final OutboxWriteService outboxWriteService;
	private final KafkaTemplate<String, CompraEvent> kafkaTemplate;
	private final JsonMapper jsonMapper;
	private final MensageriaCounters mensageriaCounters;
	private final int batchSize;

	public OutboxPublisher(
			OutboxRepository outboxRepository,
			OutboxWriteService outboxWriteService,
			KafkaTemplate<String, CompraEvent> kafkaTemplate,
			JsonMapper jsonMapper,
			MensageriaCounters mensageriaCounters,
			@Value("${compra.outbox.batch-size:50}") int batchSize) {
		this.outboxRepository = outboxRepository;
		this.outboxWriteService = outboxWriteService;
		this.kafkaTemplate = kafkaTemplate;
		this.jsonMapper = jsonMapper;
		this.mensageriaCounters = mensageriaCounters;
		this.batchSize = batchSize;
	}

	@Scheduled(fixedDelayString = "${compra.outbox.poll-interval-ms:1000}")
	public void publicarPendentes() {
		List<OutboxMessage> pendentes = outboxRepository.findByStatusOrderByIdAsc(
				OutboxStatus.PENDING,
				PageRequest.of(0, batchSize));
		for (OutboxMessage message : pendentes) {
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
				"Outbox SENT id={} key={} topic={}",
				message.getId(),
				key,
				message.getTopic());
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
