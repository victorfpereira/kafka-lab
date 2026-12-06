package br.com.eurekacode.kafkalab.dto;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CompraResponseTest {

	@Test
	void acceptedEAlreadyProcessed() {
		CompraRequest req = new CompraRequest("k1", "SKU", 1, "cli");
		CompraResponse accepted = CompraResponse.accepted(req);
		assertThat(accepted.isAlreadyProcessed()).isFalse();
		assertThat(accepted.status()).isEqualTo("accepted");

		CompraResponse again = CompraResponse.alreadyProcessed(req, accepted);
		assertThat(again.isAlreadyProcessed()).isTrue();
		assertThat(again.compra()).isEqualTo(req);

		CompraResponse semPrevious = CompraResponse.alreadyProcessed(req, null);
		assertThat(semPrevious.compra()).isEqualTo(req);
	}
}
