package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraView;
import java.util.Optional;
import org.springframework.stereotype.Service;

/**
 * GET /compras/{key} lê Postgres (fonte de verdade do domínio).
 */
@Service
public class CompraConsultaService {

	private final CompraPersistenceService compraPersistenceService;

	public CompraConsultaService(CompraPersistenceService compraPersistenceService) {
		this.compraPersistenceService = compraPersistenceService;
	}

	public Optional<CompraView> buscarPorIdempotencyKey(String idempotencyKey) {
		return compraPersistenceService.buscarPorIdempotencyKey(idempotencyKey).map(CompraView::from);
	}
}
