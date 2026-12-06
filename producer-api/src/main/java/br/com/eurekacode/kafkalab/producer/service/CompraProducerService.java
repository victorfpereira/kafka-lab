package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.dto.CompraResponse;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * POST /compras: persiste RECEBIDA + publica no Kafka (ainda sem outbox).
 */
@Service
public class CompraProducerService {

	private static final Logger log = LoggerFactory.getLogger(CompraProducerService.class);

	private final IdempotencyStore<CompraResponse> producerIdempotencyStore;
	private final CompraPersistenceService compraPersistenceService;
	private final KafkaTemplate<String, CompraEvent> kafkaTemplate;

	public CompraProducerService(
			IdempotencyStore<CompraResponse> producerIdempotencyStore,
			CompraPersistenceService compraPersistenceService,
			KafkaTemplate<String, CompraEvent> kafkaTemplate) {
		this.producerIdempotencyStore = producerIdempotencyStore;
		this.compraPersistenceService = compraPersistenceService;
		this.kafkaTemplate = kafkaTemplate;
	}

	public CompraResponse publicar(CompraRequest request, String correlationId) {
		String key = request.idempotencyKey();
		CompraResponse resposta = CompraResponse.accepted(request);

		if (producerIdempotencyStore.alreadyExists(key)) {
			log.info("Idempotência (producer/Redis): chave '{}' já aceita. correlationId={}", key, correlationId);
			return CompraResponse.alreadyProcessed(
					request,
					producerIdempotencyStore.get(key).orElse(resposta));
		}

		if (compraPersistenceService.buscarPorIdempotencyKey(key).isPresent()) {
			producerIdempotencyStore.putIfAbsent(key, resposta);
			log.info("Idempotência (producer/Postgres): compra '{}' já existe. correlationId={}", key, correlationId);
			return CompraResponse.alreadyProcessed(request, resposta);
		}

		try {
			compraPersistenceService.registrarRecebida(request, correlationId);
		}
		catch (DataIntegrityViolationException ex) {
			log.info("Corrida de idempotência na chave '{}': tratando como already_processed", key);
			producerIdempotencyStore.putIfAbsent(key, resposta);
			return CompraResponse.alreadyProcessed(request, resposta);
		}

		CompraEvent event = new CompraEvent(
				request.idempotencyKey(),
				request.produtoId(),
				request.quantidade(),
				request.clienteId(),
				correlationId);

		ProducerRecord<String, CompraEvent> record = new ProducerRecord<>(KafkaTopics.COMPRA_CRIADA, key, event);
		CorrelationSupport.applyToRecord(record, correlationId);
		kafkaTemplate.send(record);
		producerIdempotencyStore.putIfAbsent(key, resposta);

		log.info(
				"Compra RECEBIDA + publicada: topic={}, key={}, produto={}, qtd={}, cliente={}, correlationId={}",
				KafkaTopics.COMPRA_CRIADA,
				key,
				request.produtoId(),
				request.quantidade(),
				request.clienteId(),
				correlationId);
		return resposta;
	}
}
