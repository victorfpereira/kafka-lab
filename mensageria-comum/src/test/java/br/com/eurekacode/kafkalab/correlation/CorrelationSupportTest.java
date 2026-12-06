package br.com.eurekacode.kafkalab.correlation;

import static org.assertj.core.api.Assertions.assertThat;

import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

class CorrelationSupportTest {

	@AfterEach
	void limparMdc() {
		CorrelationSupport.clearMdc();
	}

	@Test
	void resolvePrefereHeaderSobreTraceEUuid() {
		assertThat(CorrelationSupport.resolveOrCreate("corr-1", "trace-9")).isEqualTo("corr-1");
		assertThat(CorrelationSupport.resolveOrCreate(null, "trace-9")).isEqualTo("trace-9");
		assertThat(CorrelationSupport.resolveOrCreate("  ", null)).isNotBlank();
	}

	@Test
	void applyToRecordGravaHeaderKafka() {
		ProducerRecord<String, String> record = new ProducerRecord<>("t", "k", "v");
		CorrelationSupport.applyToRecord(record, "corr-kafka");
		assertThat(record.headers().lastHeader(KafkaConstants.CORRELATION_HEADER).value())
				.isEqualTo("corr-kafka".getBytes(StandardCharsets.UTF_8));
		CorrelationSupport.applyToRecord(record, " ");
		assertThat(record.headers().headers(KafkaConstants.CORRELATION_HEADER)).hasSize(1);
	}

	@Test
	void fromHeadersPrefereKafkaDepoisPayload() {
		assertThat(CorrelationSupport.fromHeaders("hdr", "payload")).isEqualTo("hdr");
		assertThat(CorrelationSupport.fromHeaders(" ", "payload")).isEqualTo("payload");
		assertThat(CorrelationSupport.fromHeaders(null, null)).isNull();
		assertThat(CorrelationSupport.resolveOrCreate("  hdr  ")).isEqualTo("hdr");
	}

	@Test
	void runWithMdcPreencheELimpa() {
		CorrelationSupport.runWithMdc("corr-mdc", () ->
				assertThat(MDC.get(KafkaConstants.MDC_CORRELATION_KEY)).isEqualTo("corr-mdc"));
		assertThat(MDC.get(KafkaConstants.MDC_CORRELATION_KEY)).isNull();
		CorrelationSupport.putMdc(" ");
		assertThat(MDC.get(KafkaConstants.MDC_CORRELATION_KEY)).isNull();
	}
}
