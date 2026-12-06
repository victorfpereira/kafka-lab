package br.com.eurekacode.kafkalab.consumer.kafka;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.metrics.MensageriaCounters;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

@ExtendWith(MockitoExtension.class)
class CompraFalhadaRecovererTest {

	@Mock
	private CompraPersistenceService compraPersistenceService;

	@Mock
	private DeadLetterPublishingRecoverer deadLetterPublishingRecoverer;

	@Mock
	private MensageriaCounters mensageriaCounters;

	private CompraFalhadaRecoverer recoverer;

	@BeforeEach
	void setUp() {
		recoverer = new CompraFalhadaRecoverer(
				compraPersistenceService,
				deadLetterPublishingRecoverer,
				mensageriaCounters);
	}

	@Test
	void marcaFalhaEEnviaDlq() {
		CompraEvent event = new CompraEvent("k1", "SKU-FAIL", 1, "cli", "corr");
		ConsumerRecord<String, CompraEvent> record =
				new ConsumerRecord<>("compra.criada", 0, 0L, "k1", event);
		record.headers().add(KafkaConstants.CORRELATION_HEADER, "corr".getBytes());

		recoverer.accept(record, new IllegalStateException("boom"));

		verify(compraPersistenceService).marcarFalhada(eq(event), eq("corr"));
		verify(mensageriaCounters).incrementFalhada();
		verify(deadLetterPublishingRecoverer).accept(eq(record), any(Exception.class));
	}

	@Test
	void payloadInvalidoSoEnviaDlq() {
		ConsumerRecord<String, Object> record =
				new ConsumerRecord<>("compra.criada", 0, 0L, "k1", "nao-e-evento");
		recoverer.accept(record, new IllegalStateException("boom"));
		verify(compraPersistenceService, never()).marcarFalhada(any(CompraEvent.class), any());
		verify(deadLetterPublishingRecoverer).accept(eq(record), any(Exception.class));
	}
}
