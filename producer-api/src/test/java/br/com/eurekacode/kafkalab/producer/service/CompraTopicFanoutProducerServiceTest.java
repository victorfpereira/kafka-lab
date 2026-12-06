package br.com.eurekacode.kafkalab.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;

import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

@ExtendWith(MockitoExtension.class)
class CompraTopicFanoutProducerServiceTest {

	@Mock
	private KafkaTemplate<String, CompraEvent> kafkaTemplate;

	@Test
	void topicCriadaECanceladaPublicamNosTopicosCertos() {
		CompraTopicProducerService topic = new CompraTopicProducerService(kafkaTemplate);
		CompraRequest req = new CompraRequest("k1", "SKU-T", 1, "cli");

		assertThat(topic.publicarCriada(req, "corr").isAlreadyProcessed()).isFalse();
		assertThat(topic.publicarCancelada(req, "corr").isAlreadyProcessed()).isFalse();

		ArgumentCaptor<ProducerRecord<String, CompraEvent>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
		verify(kafkaTemplate, org.mockito.Mockito.times(2)).send(captor.capture());
		assertThat(captor.getAllValues().get(0).topic()).isEqualTo(KafkaTopics.TOPIC_CRIADA);
		assertThat(captor.getAllValues().get(1).topic()).isEqualTo(KafkaTopics.TOPIC_CANCELADA);
	}

	@Test
	void fanoutPublicaNoTopicoFanout() {
		CompraFanoutProducerService fanout = new CompraFanoutProducerService(kafkaTemplate);
		fanout.publicarNotificacao(new CompraRequest("k2", "SKU-F", 1, "cli"), "corr");

		ArgumentCaptor<ProducerRecord<String, CompraEvent>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
		verify(kafkaTemplate).send(captor.capture());
		assertThat(captor.getValue().topic()).isEqualTo(KafkaTopics.FANOUT);
	}
}
