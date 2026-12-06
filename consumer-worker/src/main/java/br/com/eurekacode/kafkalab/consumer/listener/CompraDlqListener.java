package br.com.eurekacode.kafkalab.consumer.listener;

import br.com.eurekacode.kafkalab.consumer.service.CompraProcessCounter;
import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class CompraDlqListener {

	private static final Logger log = LoggerFactory.getLogger(CompraDlqListener.class);

	private final CompraProcessCounter compraProcessCounter;

	public CompraDlqListener(CompraProcessCounter compraProcessCounter) {
		this.compraProcessCounter = compraProcessCounter;
	}

	@KafkaListener(topics = KafkaTopics.COMPRA_DLQ, groupId = "${compra.kafka.consumer-group:kafkalab-compra}-dlq")
	public void onDlq(
			@Payload CompraEvent event,
			@Header(name = KafkaConstants.CORRELATION_HEADER, required = false) String correlationHeader) {
		String correlationId = CorrelationSupport.resolveOrCreate(
				CorrelationSupport.fromHeaders(correlationHeader, event.correlationId()));
		CorrelationSupport.runWithMdc(correlationId, () -> {
			compraProcessCounter.incrementDlqAndGet();
			log.warn(
					"Mensagem no DLT {}: key={}, produto={}, corr={}",
					KafkaTopics.COMPRA_DLQ,
					event.idempotencyKey(),
					event.produtoId(),
					correlationId);
		});
	}
}
