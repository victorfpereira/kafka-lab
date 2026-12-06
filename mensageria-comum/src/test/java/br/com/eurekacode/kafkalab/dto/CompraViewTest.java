package br.com.eurekacode.kafkalab.dto;

import static org.assertj.core.api.Assertions.assertThat;

import br.com.eurekacode.kafkalab.domain.Compra;
import br.com.eurekacode.kafkalab.domain.CompraStatus;
import org.junit.jupiter.api.Test;

class CompraViewTest {

	@Test
	void fromCopiaCampos() {
		Compra compra = new Compra();
		compra.setIdempotencyKey("k1");
		compra.setProdutoId("SKU");
		compra.setQuantidade(2);
		compra.setClienteId("cli");
		compra.setStatus(CompraStatus.RECEBIDA);
		compra.setCorrelationId("corr");

		CompraView view = CompraView.from(compra);
		assertThat(view.idempotencyKey()).isEqualTo("k1");
		assertThat(view.status()).isEqualTo(CompraStatus.RECEBIDA);
		assertThat(view.correlationId()).isEqualTo("corr");
	}
}
