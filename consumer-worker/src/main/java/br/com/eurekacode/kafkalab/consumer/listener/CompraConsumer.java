package br.com.eurekacode.kafkalab.consumer.listener;

import br.com.eurekacode.kafkalab.consumer.service.CompraProcessCounter;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Consumer do passo 1: processa e marca Redis. Retry/DLT ficam para o passo 2.
 */
@Component
public class CompraConsumer {

	private static final Logger log = LoggerFactory.getLogger(CompraConsumer.class);

	private final IdempotencyStore<Boolean> consumerIdempotencyStore;
	private final CompraProcessCounter compraProcessCounter;

	public CompraConsumer(
			IdempotencyStore<Boolean> consumerIdempotencyStore,
			CompraProcessCounter compraProcessCounter) {
		this.consumerIdempotencyStore = consumerIdempotencyStore;
		this.compraProcessCounter = compraProcessCounter;
	}

	@KafkaListener(topics = KafkaTopics.COMPRA_CRIADA, groupId = "${compra.kafka.consumer-group:kafkalab-compra}")
	public void onCompraCriada(@Payload CompraEvent event) {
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
				event.correlationId());

		compraProcessCounter.incrementAndGet();
		consumerIdempotencyStore.putIfAbsent(key, Boolean.TRUE);
		log.info("Compra '{}' concluída (marcador Redis consumer).", key);
	}
}
