package br.com.eurekacode.kafkalab.correlation;

import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.MDC;

public final class CorrelationSupport {

	private CorrelationSupport() {
	}

	public static String resolveOrCreate(String headerValue) {
		return resolveOrCreate(headerValue, null);
	}

	/**
	 * Preferência: header {@code X-Correlation-Id} → traceId ativo (OTel) → UUID.
	 */
	public static String resolveOrCreate(String headerValue, String activeTraceId) {
		if (headerValue != null && !headerValue.isBlank()) {
			return headerValue.trim();
		}
		if (activeTraceId != null && !activeTraceId.isBlank()) {
			return activeTraceId.trim();
		}
		return UUID.randomUUID().toString();
	}

	public static void applyToRecord(ProducerRecord<?, ?> record, String correlationId) {
		if (correlationId == null || correlationId.isBlank()) {
			return;
		}
		record.headers().add(
				KafkaConstants.CORRELATION_HEADER,
				correlationId.getBytes(StandardCharsets.UTF_8));
	}

	public static String fromHeaders(String kafkaHeader, String payloadCorrelation) {
		if (kafkaHeader != null && !kafkaHeader.isBlank()) {
			return kafkaHeader.trim();
		}
		if (payloadCorrelation != null && !payloadCorrelation.isBlank()) {
			return payloadCorrelation.trim();
		}
		return null;
	}

	public static void putMdc(String correlationId) {
		if (correlationId != null && !correlationId.isBlank()) {
			MDC.put(KafkaConstants.MDC_CORRELATION_KEY, correlationId);
		}
	}

	public static void clearMdc() {
		MDC.remove(KafkaConstants.MDC_CORRELATION_KEY);
	}

	public static void runWithMdc(String correlationId, Runnable action) {
		putMdc(correlationId);
		try {
			action.run();
		}
		finally {
			clearMdc();
		}
	}
}
