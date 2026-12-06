package br.com.eurekacode.kafkalab.consumer.listener;

import static org.mockito.Mockito.verify;

import br.com.eurekacode.kafkalab.consumer.service.DemoEventCounter;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TopicFanoutConsumersUnitTest {

	@Mock
	private DemoEventCounter demoEventCounter;

	@InjectMocks
	private CompraTopicCriadaConsumer topicCriadaConsumer;

	@InjectMocks
	private CompraTopicCanceladaConsumer topicCanceladaConsumer;

	@InjectMocks
	private CompraTopicAuditConsumer topicAuditConsumer;

	@InjectMocks
	private CompraFanoutEmailConsumer fanoutEmailConsumer;

	@InjectMocks
	private CompraFanoutSmsConsumer fanoutSmsConsumer;

	@Test
	void listenersIncrementamContadores() {
		CompraEvent event = new CompraEvent("k1", "SKU", 1, "cli", "corr");

		topicCriadaConsumer.onCriada(event, "corr");
		topicCanceladaConsumer.onCancelada(event, "corr");
		topicAuditConsumer.onQualquerEvento(event, "compra.topic.criada", "corr");
		fanoutEmailConsumer.onEmail(event, "corr");
		fanoutSmsConsumer.onSms(event, "corr");

		verify(demoEventCounter).incrementTopicCriada();
		verify(demoEventCounter).incrementTopicCancelada();
		verify(demoEventCounter).incrementTopicAudit();
		verify(demoEventCounter).incrementFanoutEmail();
		verify(demoEventCounter).incrementFanoutSms();
	}
}
