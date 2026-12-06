package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.dto.CompraResponse;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Demo passo 3: publica direto em tópicos por tipo de evento (atalho, sem outbox/idempotência).
 */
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
		CompraEvent event = toEvent(request, correlationId);
		kafkaTemplate.send(topic, request.idempotencyKey(), event);
		log.info(
				"Evento publicado (demo topic): topic={}, key={}, produto={}, correlationId={}",
				topic,
				request.idempotencyKey(),
				request.produtoId(),
				correlationId);
		return CompraResponse.accepted(request);
	}

	private CompraEvent toEvent(CompraRequest request, String correlationId) {
		return new CompraEvent(
				request.idempotencyKey(),
				request.produtoId(),
				request.quantidade(),
				request.clienteId(),
				correlationId);
	}
}
