package br.com.eurekacode.kafkalab.producer.service;

import br.com.eurekacode.kafkalab.dto.CompraResponse;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import java.util.Optional;
import org.springframework.stereotype.Service;

/**
 * GET /compras/{key} no passo 1 lê só o cache Redis do producer (sem Postgres ainda).
 */
@Service
public class CompraConsultaService {

	private final IdempotencyStore<CompraResponse> producerIdempotencyStore;

	public CompraConsultaService(IdempotencyStore<CompraResponse> producerIdempotencyStore) {
		this.producerIdempotencyStore = producerIdempotencyStore;
	}

	public Optional<CompraResponse> buscarPorIdempotencyKey(String idempotencyKey) {
		return producerIdempotencyStore.get(idempotencyKey);
	}
}
