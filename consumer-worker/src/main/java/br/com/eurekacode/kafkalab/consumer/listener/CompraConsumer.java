package br.com.eurekacode.kafkalab.consumer.listener;

import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Consumer mínimo do scaffold. Retry/DLQ/idempotência Redis ficam para os próximos passos.
 */
@Component
public class CompraConsumer {

	private static final Logger log = LoggerFactory.getLogger(CompraConsumer.class);

	@KafkaListener(topics = KafkaTopics.COMPRA_CRIADA, groupId = "${compra.kafka.consumer-group:kafkalab-compra}")
	public void onCompraCriada(@Payload CompraEvent event) {
		log.info("compra consumida key={} produto={} qty={} cliente={} corr={}",
				event.idempotencyKey(),
				event.produtoId(),
				event.quantidade(),
				event.clienteId(),
				event.correlationId());
	}
}
