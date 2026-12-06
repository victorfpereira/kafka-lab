package br.com.eurekacode.kafkalab.consumer.listener;

import br.com.eurekacode.kafkalab.consumer.service.DemoEventCounter;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class CompraTopicCriadaConsumer {

	private static final Logger log = LoggerFactory.getLogger(CompraTopicCriadaConsumer.class);

	private final DemoEventCounter demoEventCounter;

	public CompraTopicCriadaConsumer(DemoEventCounter demoEventCounter) {
		this.demoEventCounter = demoEventCounter;
	}

	@KafkaListener(
			topics = KafkaTopics.TOPIC_CRIADA,
			groupId = "${compra.topic.group-criada:kafkalab-topic-criada}")
	public void onCriada(@Payload CompraEvent event) {
		demoEventCounter.incrementTopicCriada();
		log.info(
				"[TOPIC-CRIADA] topic={} key={} produto={} corr={}",
				KafkaTopics.TOPIC_CRIADA,
				event.idempotencyKey(),
				event.produtoId(),
				event.correlationId());
	}
}
