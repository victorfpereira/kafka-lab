package br.com.eurekacode.kafkalab.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class DemoEventCounterTest {

	@Test
	void incrementaTodosOsContadores() {
		DemoEventCounter counter = new DemoEventCounter();
		assertThat(counter.incrementTopicCriada()).isEqualTo(1);
		assertThat(counter.incrementTopicCancelada()).isEqualTo(1);
		assertThat(counter.incrementTopicAudit()).isEqualTo(1);
		assertThat(counter.incrementFanoutEmail()).isEqualTo(1);
		assertThat(counter.incrementFanoutSms()).isEqualTo(1);
		assertThat(counter.getTopicCriada()).isEqualTo(1);
		assertThat(counter.getTopicCancelada()).isEqualTo(1);
		assertThat(counter.getTopicAudit()).isEqualTo(1);
		assertThat(counter.getFanoutEmail()).isEqualTo(1);
		assertThat(counter.getFanoutSms()).isEqualTo(1);
	}
}
