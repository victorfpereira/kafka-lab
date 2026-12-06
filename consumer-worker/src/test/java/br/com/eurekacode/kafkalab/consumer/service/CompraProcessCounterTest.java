package br.com.eurekacode.kafkalab.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CompraProcessCounterTest {

	@Test
	void incrementaProcessadosEDlq() {
		CompraProcessCounter counter = new CompraProcessCounter();
		assertThat(counter.incrementAndGet()).isEqualTo(1);
		assertThat(counter.incrementDlqAndGet()).isEqualTo(1);
		assertThat(counter.get()).isEqualTo(1);
		assertThat(counter.getDlq()).isEqualTo(1);
	}
}
