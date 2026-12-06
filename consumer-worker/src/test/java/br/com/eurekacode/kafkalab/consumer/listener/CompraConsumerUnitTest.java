package br.com.eurekacode.kafkalab.consumer.listener;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.kafkalab.consumer.service.CompraProcessCounter;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.metrics.MensageriaCounters;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CompraConsumerUnitTest {

	@Mock
	private IdempotencyStore<Boolean> consumerIdempotencyStore;

	@Mock
	private CompraPersistenceService compraPersistenceService;

	@Mock
	private CompraProcessCounter compraProcessCounter;

	@Mock
	private MensageriaCounters mensageriaCounters;

	private CompraConsumer consumer;

	@BeforeEach
	void setUp() {
		consumer = new CompraConsumer(
				consumerIdempotencyStore,
				compraPersistenceService,
				compraProcessCounter,
				mensageriaCounters);
	}

	@Test
	void ignoraSeJaProcessadaNoRedis() {
		when(consumerIdempotencyStore.alreadyExists("k1")).thenReturn(true);
		consumer.onCompraCriada(new CompraEvent("k1", "SKU", 1, "cli", "corr"), "corr");
		verify(compraPersistenceService, never()).marcarProcessada(any(), any());
	}

	@Test
	void processaComSucesso() {
		when(consumerIdempotencyStore.alreadyExists("k2")).thenReturn(false);
		when(compraProcessCounter.incrementAndGet()).thenReturn(1);

		consumer.onCompraCriada(new CompraEvent("k2", "SKU", 1, "cli", "corr"), "corr");

		verify(compraPersistenceService).marcarProcessada(any(CompraEvent.class), eq("corr"));
		verify(mensageriaCounters).incrementProcessada();
		verify(consumerIdempotencyStore).putIfAbsent("k2", Boolean.TRUE);
	}

	@Test
	void skuFailLancaExcecao() {
		when(consumerIdempotencyStore.alreadyExists("k3")).thenReturn(false);
		assertThatThrownBy(() -> consumer.onCompraCriada(
						new CompraEvent("k3", KafkaConstants.PRODUTO_FALHA, 1, "cli", "corr"),
						"corr"))
				.isInstanceOf(IllegalStateException.class);
		verify(compraPersistenceService, never()).marcarProcessada(any(), any());
	}
}
