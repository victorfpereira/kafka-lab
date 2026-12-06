package br.com.eurekacode.kafkalab.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * Payload HTTP de criação de compra.
 * {@code idempotencyKey} pode vir no body ou no header {@code Idempotency-Key}.
 */
public record CompraRequest(
		String idempotencyKey,
		@NotBlank String produtoId,
		@NotNull @Min(1) Integer quantidade,
		@NotBlank String clienteId) {
}
