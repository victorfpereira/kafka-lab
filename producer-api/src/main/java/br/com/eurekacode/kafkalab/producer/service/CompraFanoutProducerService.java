package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.dto.CompraResponse;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/** Demo fanout: publish direto no Kafka (atalho; fora do outbox). */
@Service
public class CompraFanoutProducerService {

	private static final Logger log = LoggerFactory.getLogger(CompraFanoutProducerService.class);

	private final KafkaTemplate<String, CompraEvent> kafkaTemplate;

	public CompraFanoutProducerService(KafkaTemplate<String, CompraEvent> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	public CompraResponse publicarNotificacao(CompraRequest request, String correlationId) {
		CompraEvent event = new CompraEvent(
				request.idempotencyKey(),
				request.produtoId(),
				request.quantidade(),
				request.clienteId(),
				correlationId);
		ProducerRecord<String, CompraEvent> record =
				new ProducerRecord<>(KafkaTopics.FANOUT, request.idempotencyKey(), event);
		CorrelationSupport.applyToRecord(record, correlationId);
		kafkaTemplate.send(record);
		log.info(
				"Notificação publicada (demo fanout): topic={}, key={}, produto={}, correlationId={}",
				KafkaTopics.FANOUT,
				request.idempotencyKey(),
				request.produtoId(),
				correlationId);
		return CompraResponse.accepted(request);
	}
}
