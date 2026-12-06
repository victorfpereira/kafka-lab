package br.com.eurekacode.kafkalab.consumer.kafka;

import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import br.com.eurekacode.kafkalab.metrics.MensageriaCounters;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.stereotype.Component;

/**
 * Após esgotar retries: marca {@code FALHA} no Postgres e publica no DLT.
 */
@Component
public class CompraFalhadaRecoverer implements ConsumerRecordRecoverer {

	private static final Logger log = LoggerFactory.getLogger(CompraFalhadaRecoverer.class);

	private final CompraPersistenceService compraPersistenceService;
	private final DeadLetterPublishingRecoverer deadLetterPublishingRecoverer;
	private final MensageriaCounters mensageriaCounters;

	public CompraFalhadaRecoverer(
			CompraPersistenceService compraPersistenceService,
			DeadLetterPublishingRecoverer deadLetterPublishingRecoverer,
			MensageriaCounters mensageriaCounters) {
		this.compraPersistenceService = compraPersistenceService;
		this.deadLetterPublishingRecoverer = deadLetterPublishingRecoverer;
		this.mensageriaCounters = mensageriaCounters;
	}

	@Override
	public void accept(ConsumerRecord<?, ?> record, Exception exception) {
		marcarFalhadaSePossivel(record, exception);
		deadLetterPublishingRecoverer.accept(record, exception);
	}

	private void marcarFalhadaSePossivel(ConsumerRecord<?, ?> record, Exception exception) {
		try {
			Object value = record.value();
			if (!(value instanceof CompraEvent event)) {
				log.warn(
						"Recoverer: payload não é CompraEvent ({}), só envia ao DLT",
						value == null ? "null" : value.getClass().getName());
				return;
			}

			String headerCorr = headerAsString(record.headers().lastHeader(KafkaConstants.CORRELATION_HEADER));
			String correlationId = CorrelationSupport.resolveOrCreate(
					CorrelationSupport.fromHeaders(headerCorr, event.correlationId()));

			CorrelationSupport.runWithMdc(correlationId, () -> {
				compraPersistenceService.marcarFalhada(event, correlationId);
				mensageriaCounters.incrementFalhada();
				log.warn(
						"Compra '{}' marcada como FALHA (retries esgotados → DLT). causa={}",
						event.idempotencyKey(),
						exception.getMessage());
			});
		}
		catch (Exception ex) {
			log.error("Não foi possível persistir FALHA no recoverer; mensagem segue para DLT", ex);
		}
	}

	private String headerAsString(Header header) {
		if (header == null || header.value() == null) {
			return null;
		}
		return new String(header.value(), StandardCharsets.UTF_8);
	}
}
