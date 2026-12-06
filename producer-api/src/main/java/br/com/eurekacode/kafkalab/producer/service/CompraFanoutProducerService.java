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
 * Demo passo 4: um publish em {@link KafkaTopics#FANOUT}; email/sms são consumer groups distintos.
 */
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
		kafkaTemplate.send(KafkaTopics.FANOUT, request.idempotencyKey(), event);
		log.info(
				"Notificação publicada (demo fanout): topic={}, key={}, produto={}, correlationId={}",
				KafkaTopics.FANOUT,
				request.idempotencyKey(),
				request.produtoId(),
				correlationId);
		return CompraResponse.accepted(request);
	}
}
