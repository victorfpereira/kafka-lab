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
public class CompraFanoutEmailConsumer {

	private static final Logger log = LoggerFactory.getLogger(CompraFanoutEmailConsumer.class);

	private final DemoEventCounter demoEventCounter;

	public CompraFanoutEmailConsumer(DemoEventCounter demoEventCounter) {
		this.demoEventCounter = demoEventCounter;
	}

	@KafkaListener(
			topics = KafkaTopics.FANOUT,
			groupId = "${compra.fanout.group-email:kafkalab-fanout-email}")
	public void onEmail(@Payload CompraEvent event) {
		demoEventCounter.incrementFanoutEmail();
		log.info(
				"[FANOUT-EMAIL] topic={} key={} produto={} corr={}",
				KafkaTopics.FANOUT,
				event.idempotencyKey(),
				event.produtoId(),
				event.correlationId());
	}
}
