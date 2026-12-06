package br.com.eurekacode.kafkalab.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;

@ExtendWith(MockitoExtension.class)
class DlqReprocessServiceTest {

	@Mock
	private ConsumerFactory<String, CompraEvent> consumerFactory;

	@Mock
	private KafkaTemplate<String, CompraEvent> kafkaTemplate;

	@Mock
	private IdempotencyStore<Boolean> consumerIdempotencyStore;

	@Mock
	private CompraPersistenceService compraPersistenceService;

	@Mock
	private Consumer<String, CompraEvent> kafkaConsumer;

	private DlqReprocessService service;

	@BeforeEach
	void setUp() {
		service = new DlqReprocessService(
				consumerFactory,
				kafkaTemplate,
				consumerIdempotencyStore,
				compraPersistenceService,
				"compra.dlq",
				"compra.criada",
				"kafkalab-dlq-reprocess");
		when(consumerFactory.createConsumer(anyString(), anyString())).thenReturn(kafkaConsumer);
	}

	@Test
	@SuppressWarnings("unchecked")
	void reprocessarConsomeLimpaRedisERepublica() {
		CompraEvent event = new CompraEvent("k1", "SKU-OK", 1, "cli", "corr");
		TopicPartition tp = new TopicPartition("compra.dlq", 0);
		ConsumerRecord<String, CompraEvent> record =
				new ConsumerRecord<>("compra.dlq", 0, 0L, "k1", event);
		ConsumerRecords<String, CompraEvent> batch =
				new ConsumerRecords<>(Map.of(tp, List.of(record)));
		ConsumerRecords<String, CompraEvent> empty =
				new ConsumerRecords<>(Collections.emptyMap());

		when(kafkaConsumer.poll(any(Duration.class))).thenReturn(batch, empty);
		when(kafkaConsumer.assignment()).thenReturn(java.util.Set.of(tp));
		when(kafkaConsumer.endOffsets(anyCollection())).thenReturn(Map.of(tp, 1L));
		when(kafkaConsumer.position(tp)).thenReturn(1L);
		when(consumerIdempotencyStore.delete("k1")).thenReturn(true);

		var result = service.reprocessar(5);

		assertThat(result.reprocessed()).isEqualTo(1);
		assertThat(result.idempotencyKeys()).containsExactly("k1");
		assertThat(result.remainingInDlq()).isZero();
		verify(compraPersistenceService).marcarReprocessando(eq(event), eq("corr"));
		verify(kafkaTemplate).send(any(ProducerRecord.class));
		verify(kafkaConsumer).commitSync();
	}
}
