package br.com.eurekacode.kafkalab.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import br.com.eurekacode.kafkalab.domain.CompraRepository;
import br.com.eurekacode.kafkalab.domain.CompraStatus;
import br.com.eurekacode.kafkalab.domain.OutboxRepository;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class MensageriaDomainMetricsTest {

	@Mock
	private CompraRepository compraRepository;

	@Mock
	private OutboxRepository outboxRepository;

	@Test
	void bindToRegistraGaugesPorStatus() {
		when(compraRepository.countByStatus(CompraStatus.RECEBIDA)).thenReturn(2L);
		when(compraRepository.countByStatus(CompraStatus.PROCESSADA)).thenReturn(3L);
		when(compraRepository.countByStatus(CompraStatus.FALHA)).thenReturn(1L);
		when(compraRepository.countByStatus(CompraStatus.REPROCESSANDO)).thenReturn(0L);
		when(outboxRepository.countByStatus(OutboxStatus.PENDING)).thenReturn(4L);
		when(outboxRepository.countByStatus(OutboxStatus.SENT)).thenReturn(5L);

		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		new MensageriaDomainMetrics(compraRepository, outboxRepository).bindTo(registry);

		assertThat(registry.get("mensageria.compras").tag("status", "RECEBIDA").gauge().value()).isEqualTo(2.0);
		assertThat(registry.get("mensageria.compras").tag("status", "PROCESSADA").gauge().value()).isEqualTo(3.0);
		assertThat(registry.get("mensageria.compras").tag("status", "FALHA").gauge().value()).isEqualTo(1.0);
		assertThat(registry.get("mensageria.compras").tag("status", "REPROCESSANDO").gauge().value()).isZero();
		assertThat(registry.get("mensageria.outbox").tag("status", "PENDING").gauge().value()).isEqualTo(4.0);
		assertThat(registry.get("mensageria.outbox").tag("status", "SENT").gauge().value()).isEqualTo(5.0);
	}
}
