package br.com.eurekacode.kafkalab.producer.controller;

import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.dto.CompraResponse;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.producer.service.CompraConsultaService;
import br.com.eurekacode.kafkalab.producer.service.CompraProducerService;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/compras")
public class CompraController {

	private final CompraProducerService compraProducerService;
	private final CompraConsultaService compraConsultaService;

	public CompraController(
			CompraProducerService compraProducerService,
			CompraConsultaService compraConsultaService) {
		this.compraProducerService = compraProducerService;
		this.compraConsultaService = compraConsultaService;
	}

	@GetMapping("/{idempotencyKey}")
	public ResponseEntity<CompraResponse> buscar(@PathVariable String idempotencyKey) {
		return compraConsultaService.buscarPorIdempotencyKey(idempotencyKey)
				.map(ResponseEntity::ok)
				.orElseThrow(() -> new ResponseStatusException(
						HttpStatus.NOT_FOUND,
						"Compra não encontrada para idempotencyKey=" + idempotencyKey));
	}

	@PostMapping
	public ResponseEntity<CompraResponse> criar(
			@Valid @RequestBody CompraRequest request,
			@RequestHeader(value = KafkaConstants.IDEMPOTENCY_HEADER, required = false) String idempotencyHeader,
			@RequestHeader(value = KafkaConstants.CORRELATION_HEADER, required = false) String correlationHeader) {
		CompraRequest efetiva = resolverRequest(request, idempotencyHeader);
		String correlationId = resolverCorrelation(correlationHeader, efetiva.idempotencyKey());
		CompraResponse response = compraProducerService.publicar(efetiva, correlationId);

		HttpStatus status = response.isAlreadyProcessed() ? HttpStatus.OK : HttpStatus.ACCEPTED;
		return ResponseEntity.status(status)
				.header(KafkaConstants.CORRELATION_HEADER, correlationId)
				.body(response);
	}

	private CompraRequest resolverRequest(CompraRequest request, String idempotencyHeader) {
		String key = primeiraNaoVazia(request.idempotencyKey(), idempotencyHeader);
		if (key == null) {
			throw new ResponseStatusException(
					HttpStatus.BAD_REQUEST,
					"Informe idempotencyKey no body ou o header Idempotency-Key");
		}
		return new CompraRequest(key, request.produtoId(), request.quantidade(), request.clienteId());
	}

	private String resolverCorrelation(String correlationHeader, String fallback) {
		if (correlationHeader != null && !correlationHeader.isBlank()) {
			return correlationHeader.trim();
		}
		return fallback != null ? fallback : UUID.randomUUID().toString();
	}

	private String primeiraNaoVazia(String bodyKey, String headerKey) {
		if (bodyKey != null && !bodyKey.isBlank()) {
			return bodyKey.trim();
		}
		if (headerKey != null && !headerKey.isBlank()) {
			return headerKey.trim();
		}
		return null;
	}
}
