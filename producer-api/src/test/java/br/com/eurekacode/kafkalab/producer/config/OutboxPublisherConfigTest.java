package br.com.eurekacode.kafkalab.producer.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class OutboxPublisherConfigTest {

	@Test
	void instanceIdConfiguradoOuGerado() {
		OutboxPublisherConfig config = new OutboxPublisherConfig();
		assertThat(config.outboxInstanceId("fix-a")).isEqualTo("fix-a");
		assertThat(config.outboxInstanceId("  ")).contains("-");
		assertThat(config.outboxInstanceId(null)).isNotBlank();
	}
}
