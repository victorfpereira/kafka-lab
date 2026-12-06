package br.com.eurekacode.kafkalab.consumer.listener;

import br.com.eurekacode.kafkalab.consumer.service.DemoEventCounter;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Equivalente ao binding {@code compra.*}: escuta os dois tópicos de evento.
 */
@Component
public class CompraTopicAuditConsumer {

	private static final Logger log = LoggerFactory.getLogger(CompraTopicAuditConsumer.class);

	private final DemoEventCounter demoEventCounter;

	public CompraTopicAuditConsumer(DemoEventCounter demoEventCounter) {
		this.demoEventCounter = demoEventCounter;
	}

	@KafkaListener(
			topics = { KafkaTopics.TOPIC_CRIADA, KafkaTopics.TOPIC_CANCELADA },
			groupId = "${compra.topic.group-audit:kafkalab-topic-audit}")
	public void onQualquerEvento(
			@Payload CompraEvent event,
			@Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
		demoEventCounter.incrementTopicAudit();
		log.info(
				"[TOPIC-AUDIT] receivedTopic={} key={} produto={} corr={}",
				topic,
				event.idempotencyKey(),
				event.produtoId(),
				event.correlationId());
	}
}
