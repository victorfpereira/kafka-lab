package br.com.eurekacode.kafkalab.consumer.listener;

import br.com.eurekacode.kafkalab.consumer.service.CompraProcessCounter;
import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import br.com.eurekacode.kafkalab.metrics.MensageriaCounters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class CompraConsumer {

	private static final Logger log = LoggerFactory.getLogger(CompraConsumer.class);

	private final IdempotencyStore<Boolean> consumerIdempotencyStore;
	private final CompraPersistenceService compraPersistenceService;
	private final CompraProcessCounter compraProcessCounter;
	private final MensageriaCounters mensageriaCounters;

	public CompraConsumer(
			IdempotencyStore<Boolean> consumerIdempotencyStore,
			CompraPersistenceService compraPersistenceService,
			CompraProcessCounter compraProcessCounter,
			MensageriaCounters mensageriaCounters) {
		this.consumerIdempotencyStore = consumerIdempotencyStore;
		this.compraPersistenceService = compraPersistenceService;
		this.compraProcessCounter = compraProcessCounter;
		this.mensageriaCounters = mensageriaCounters;
	}

	@KafkaListener(topics = KafkaTopics.COMPRA_CRIADA, groupId = "${compra.kafka.consumer-group:kafkalab-compra}")
	public void onCompraCriada(
			@Payload CompraEvent event,
			@Header(name = KafkaConstants.CORRELATION_HEADER, required = false) String correlationHeader) {
		String correlationId = CorrelationSupport.resolveOrCreate(
				CorrelationSupport.fromHeaders(correlationHeader, event.correlationId()));
		CorrelationSupport.runWithMdc(correlationId, () -> processar(event, correlationId));
	}

	private void processar(CompraEvent event, String correlationId) {
		String key = event.idempotencyKey();

		if (consumerIdempotencyStore.alreadyExists(key)) {
			log.info("Idempotência (consumer/Redis): chave '{}' já processada. Ignorando.", key);
			return;
		}

		log.info(
				"Processando compra: key={}, produto={}, quantidade={}, cliente={}, corr={}",
				key,
				event.produtoId(),
				event.quantidade(),
				event.clienteId(),
				correlationId);

		if (KafkaConstants.PRODUTO_FALHA.equals(event.produtoId())) {
			log.warn("Falha controlada para produto {}. Disparando retry/DLT.", event.produtoId());
			throw new IllegalStateException(
					"Falha simulada no processamento da compra key=" + key
							+ " (produto " + KafkaConstants.PRODUTO_FALHA + ")");
		}

		compraPersistenceService.marcarProcessada(event, correlationId);
		compraProcessCounter.incrementAndGet();
		mensageriaCounters.incrementProcessada();
		consumerIdempotencyStore.putIfAbsent(key, Boolean.TRUE);
		log.info("Compra '{}' PROCESSADA (Postgres + Redis consumer).", key);
	}
}
