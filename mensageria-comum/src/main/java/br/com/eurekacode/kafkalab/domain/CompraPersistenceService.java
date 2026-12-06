package br.com.eurekacode.kafkalab.domain;

import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.dto.CompraRequest;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CompraPersistenceService {

	private final CompraRepository compraRepository;

	public CompraPersistenceService(CompraRepository compraRepository) {
		this.compraRepository = compraRepository;
	}

	@Transactional(readOnly = true)
	public Optional<Compra> buscarPorIdempotencyKey(String idempotencyKey) {
		return compraRepository.findByIdempotencyKey(idempotencyKey);
	}

	/**
	 * Grava a compra como {@link CompraStatus#RECEBIDA} no producer (mesma TX do outbox).
	 * Se a chave já existir, devolve o registro atual sem sobrescrever status terminal.
	 */
	@Transactional
	public Compra registrarRecebida(CompraRequest request, String correlationId) {
		Optional<Compra> existente = compraRepository.findByIdempotencyKey(request.idempotencyKey());
		if (existente.isPresent()) {
			return existente.get();
		}
		return salvarOuAtualizar(request, correlationId, CompraStatus.RECEBIDA);
	}

	@Transactional
	public Compra marcarProcessada(CompraEvent event, String correlationId) {
		return salvarOuAtualizar(toRequest(event), correlationId, CompraStatus.PROCESSADA);
	}

	@Transactional
	public Compra marcarFalhada(CompraEvent event, String correlationId) {
		return salvarOuAtualizar(toRequest(event), correlationId, CompraStatus.FALHA);
	}

	@Transactional
	public Compra marcarFalhada(CompraRequest request, String correlationId) {
		return salvarOuAtualizar(request, correlationId, CompraStatus.FALHA);
	}

	@Transactional
	public Compra marcarReprocessando(CompraRequest request, String correlationId) {
		return salvarOuAtualizar(request, correlationId, CompraStatus.REPROCESSANDO);
	}

	@Transactional
	public Compra marcarReprocessando(CompraEvent event, String correlationId) {
		return salvarOuAtualizar(toRequest(event), correlationId, CompraStatus.REPROCESSANDO);
	}

	private Compra salvarOuAtualizar(CompraRequest request, String correlationId, CompraStatus status) {
		Compra compra = compraRepository.findByIdempotencyKey(request.idempotencyKey())
				.orElseGet(Compra::new);

		compra.setIdempotencyKey(request.idempotencyKey());
		compra.setProdutoId(request.produtoId());
		compra.setQuantidade(request.quantidade());
		compra.setClienteId(request.clienteId());
		compra.setCorrelationId(correlationId);
		compra.setStatus(status);

		return compraRepository.save(compra);
	}

	private CompraRequest toRequest(CompraEvent event) {
		return new CompraRequest(
				event.idempotencyKey(),
				event.produtoId(),
				event.quantidade(),
				event.clienteId());
	}
}
