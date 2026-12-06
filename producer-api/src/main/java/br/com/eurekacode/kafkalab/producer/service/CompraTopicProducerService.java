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

/** Demo topic: publish direto no Kafka (atalho; fora do outbox). */
@Service
public class CompraTopicProducerService {

	private static final Logger log = LoggerFactory.getLogger(CompraTopicProducerService.class);

	private final KafkaTemplate<String, CompraEvent> kafkaTemplate;

	public CompraTopicProducerService(KafkaTemplate<String, CompraEvent> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	public CompraResponse publicarCriada(CompraRequest request, String correlationId) {
		return publicar(KafkaTopics.TOPIC_CRIADA, request, correlationId);
	}

	public CompraResponse publicarCancelada(CompraRequest request, String correlationId) {
		return publicar(KafkaTopics.TOPIC_CANCELADA, request, correlationId);
	}

	private CompraResponse publicar(String topic, CompraRequest request, String correlationId) {
		CompraEvent event = new CompraEvent(
				request.idempotencyKey(),
				request.produtoId(),
				request.quantidade(),
				request.clienteId(),
				correlationId);
		ProducerRecord<String, CompraEvent> record = new ProducerRecord<>(topic, request.idempotencyKey(), event);
		CorrelationSupport.applyToRecord(record, correlationId);
		kafkaTemplate.send(record);
		log.info(
				"Evento publicado (demo topic): topic={}, key={}, produto={}, correlationId={}",
				topic,
				request.idempotencyKey(),
				request.produtoId(),
				correlationId);
		return CompraResponse.accepted(request);
	}
}
