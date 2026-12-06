package br.com.eurekacode.kafkalab.producer.controller;

import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.dto.CompraResponse;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.producer.service.CompraProducerService;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Atalhos didáticos: caminho feliz e falha controlada (SKU-FAIL → retry → DLT).
 */
@RestController
@RequestMapping("/compras/demo")
public class CompraDemoController {

	private final CompraProducerService compraProducerService;

	public CompraDemoController(CompraProducerService compraProducerService) {
		this.compraProducerService = compraProducerService;
	}

	@PostMapping("/ok")
	public ResponseEntity<CompraResponse> caminhoFeliz(
			@RequestHeader(value = KafkaConstants.CORRELATION_HEADER, required = false) String correlationHeader) {
		return publicar(correlationHeader, "ok-", "SKU-1");
	}

	@PostMapping("/falha")
	public ResponseEntity<CompraResponse> caminhoDlq(
			@RequestHeader(value = KafkaConstants.CORRELATION_HEADER, required = false) String correlationHeader) {
		return publicar(correlationHeader, "fail-", KafkaConstants.PRODUTO_FALHA);
	}

	private ResponseEntity<CompraResponse> publicar(String correlationHeader, String prefixoKey, String produtoId) {
		String correlationId = correlationHeader != null && !correlationHeader.isBlank()
				? correlationHeader.trim()
				: UUID.randomUUID().toString();
		CompraRequest request = new CompraRequest(prefixoKey + UUID.randomUUID(), produtoId, 1, "cli-demo");
		CompraResponse response = compraProducerService.publicar(request, correlationId);
		return ResponseEntity.status(HttpStatus.ACCEPTED)
				.header(KafkaConstants.CORRELATION_HEADER, correlationId)
				.body(response);
	}
}
