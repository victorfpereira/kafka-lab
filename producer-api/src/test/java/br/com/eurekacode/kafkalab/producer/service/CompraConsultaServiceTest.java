package br.com.eurekacode.kafkalab.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import br.com.eurekacode.kafkalab.domain.Compra;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.domain.CompraStatus;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CompraConsultaServiceTest {

	@Mock
	private CompraPersistenceService compraPersistenceService;

	@InjectMocks
	private CompraConsultaService service;

	@Test
	void buscarMapeiaParaView() {
		Compra compra = new Compra();
		compra.setIdempotencyKey("k1");
		compra.setProdutoId("SKU");
		compra.setQuantidade(1);
		compra.setClienteId("cli");
		compra.setStatus(CompraStatus.RECEBIDA);
		when(compraPersistenceService.buscarPorIdempotencyKey("k1")).thenReturn(Optional.of(compra));

		assertThat(service.buscarPorIdempotencyKey("k1")).isPresent()
				.get()
				.extracting(v -> v.status())
				.isEqualTo(CompraStatus.RECEBIDA);

		when(compraPersistenceService.buscarPorIdempotencyKey("sumida")).thenReturn(Optional.empty());
		assertThat(service.buscarPorIdempotencyKey("sumida")).isEmpty();
	}
}
