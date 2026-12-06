package br.com.eurekacode.kafkalab.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * Payload HTTP de criação de compra (scaffold — regras de outbox/idempotência vêm depois).
 */
public record CompraRequest(
		@NotBlank String idempotencyKey,
		@NotBlank String produtoId,
		@NotNull @Min(1) Integer quantidade,
		@NotBlank String clienteId) {
}
