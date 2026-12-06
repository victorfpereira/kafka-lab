package br.com.eurekacode.kafkalab.dto;

/**
 * Evento publicado no Kafka. Sem lógica de domínio ainda — só o contrato mínimo.
 */
public record CompraEvent(
		String idempotencyKey,
		String produtoId,
		Integer quantidade,
		String clienteId,
		String correlationId) {
}
