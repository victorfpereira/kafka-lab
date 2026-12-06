package br.com.eurekacode.kafkalab.producer.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.kafkalab.domain.OutboxMessage;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.metrics.MensageriaCounters;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

	@Mock
	private OutboxWriteService outboxWriteService;

	@Mock
	private KafkaTemplate<String, CompraEvent> kafkaTemplate;

	@Mock
	private MensageriaCounters mensageriaCounters;

	private OutboxPublisher publisher;

	@BeforeEach
	void setUp() {
		publisher = new OutboxPublisher(
				outboxWriteService,
				kafkaTemplate,
				JsonMapper.builder().build(),
				mensageriaCounters,
				10);
	}

	@Test
	void publicarPendentesEnviaEMarcaSent() {
		OutboxMessage msg = new OutboxMessage();
		msg.setIdempotencyKey("k1");
		msg.setTopic("compra.criada");
		msg.setCorrelationId("corr");
		msg.setStatus(OutboxStatus.PENDING);
		msg.setPayload("{\"idempotencyKey\":\"k1\",\"produtoId\":\"SKU\",\"quantidade\":1,\"clienteId\":\"cli\"}");
		msg.setClaimedBy("inst");
		try {
			var idField = OutboxMessage.class.getDeclaredField("id");
			idField.setAccessible(true);
			idField.set(msg, 42L);
		}
		catch (ReflectiveOperationException ex) {
			throw new IllegalStateException(ex);
		}
		when(outboxWriteService.claimPendentes(anyInt())).thenReturn(List.of(msg));

		publisher.publicarPendentes();

		verify(kafkaTemplate).send(any(ProducerRecord.class));
		verify(outboxWriteService).marcarEnviada(eq(42L));
		verify(mensageriaCounters).incrementOutboxPublished();
	}
}
