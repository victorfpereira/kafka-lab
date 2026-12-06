package br.com.eurekacode.kafkalab.metrics;

import br.com.eurekacode.kafkalab.domain.CompraRepository;
import br.com.eurekacode.kafkalab.domain.CompraStatus;
import br.com.eurekacode.kafkalab.domain.OutboxRepository;
import br.com.eurekacode.kafkalab.domain.OutboxStatus;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.stereotype.Component;

/**
 * Gauges a partir do Postgres: compras por status e outbox PENDING/SENT.
 */
@Component
public class MensageriaDomainMetrics implements MeterBinder {

	private final CompraRepository compraRepository;
	private final OutboxRepository outboxRepository;

	public MensageriaDomainMetrics(CompraRepository compraRepository, OutboxRepository outboxRepository) {
		this.compraRepository = compraRepository;
		this.outboxRepository = outboxRepository;
	}

	@Override
	public void bindTo(MeterRegistry registry) {
		for (CompraStatus status : CompraStatus.values()) {
			Gauge.builder("mensageria.compras", compraRepository, repo -> repo.countByStatus(status))
					.description("Quantidade de compras por status no Postgres")
					.tag("status", status.name())
					.register(registry);
		}

		for (OutboxStatus status : OutboxStatus.values()) {
			Gauge.builder("mensageria.outbox", outboxRepository, repo -> repo.countByStatus(status))
					.description("Quantidade de mensagens no outbox por status")
					.tag("status", status.name())
					.register(registry);
		}
	}
}
