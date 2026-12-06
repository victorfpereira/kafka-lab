package br.com.eurekacode.kafkalab.producer.controller;

import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Publicação direta no Kafka (atalho do scaffold). Outbox + idempotência Redis entram depois.
 */
@RestController
@RequestMapping("/compras")
public class CompraController {

	private static final Logger log = LoggerFactory.getLogger(CompraController.class);

	private final KafkaTemplate<String, CompraEvent> kafkaTemplate;

	public CompraController(KafkaTemplate<String, CompraEvent> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@PostMapping
	public ResponseEntity<CompraEvent> criar(
			@Valid @RequestBody CompraRequest request,
			@RequestHeader(value = "X-Correlation-Id", required = false) String correlationId) {
		String corr = correlationId == null || correlationId.isBlank() ? request.idempotencyKey() : correlationId;
		CompraEvent event = new CompraEvent(
				request.idempotencyKey(),
				request.produtoId(),
				request.quantidade(),
				request.clienteId(),
				corr);

		kafkaTemplate.send(KafkaTopics.COMPRA_CRIADA, request.idempotencyKey(), event);
		log.info("compra publicada topic={} key={} corr={}", KafkaTopics.COMPRA_CRIADA, request.idempotencyKey(), corr);
		return ResponseEntity.status(HttpStatus.ACCEPTED).body(event);
	}
}
