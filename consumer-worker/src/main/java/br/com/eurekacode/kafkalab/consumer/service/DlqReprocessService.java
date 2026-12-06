package br.com.eurekacode.kafkalab.consumer.service;

import br.com.eurekacode.kafkalab.correlation.CorrelationSupport;
import br.com.eurekacode.kafkalab.domain.CompraPersistenceService;
import br.com.eurekacode.kafkalab.dto.CompraEvent;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Reprocessa mensagens estacionadas em {@code compra.dlq}:
 * remove key Redis do consumer, marca {@code REPROCESSANDO} e republica em {@code compra.criada}.
 * <p>
 * Sem listener contínuo na DLT — a mensagem permanece até retention ({@code compra.dlq-ttl}) ou este admin.
 */
@Service
public class DlqReprocessService {

	private static final Logger log = LoggerFactory.getLogger(DlqReprocessService.class);
	private static final Duration POLL_TIMEOUT = Duration.ofSeconds(2);

	private final ConsumerFactory<String, CompraEvent> consumerFactory;
	private final KafkaTemplate<String, CompraEvent> kafkaTemplate;
	private final IdempotencyStore<Boolean> consumerIdempotencyStore;
	private final CompraPersistenceService compraPersistenceService;
	private final String dlqTopic;
	private final String topicCriada;
	private final String reprocessGroup;

	public DlqReprocessService(
			ConsumerFactory<String, CompraEvent> consumerFactory,
			KafkaTemplate<String, CompraEvent> kafkaTemplate,
			IdempotencyStore<Boolean> consumerIdempotencyStore,
			CompraPersistenceService compraPersistenceService,
			@Value("${compra.kafka.topic-dlq:compra.dlq}") String dlqTopic,
			@Value("${compra.kafka.topic-criada:compra.criada}") String topicCriada,
			@Value("${compra.kafka.dlq-reprocess-group:kafkalab-dlq-reprocess}") String reprocessGroup) {
		this.consumerFactory = consumerFactory;
		this.kafkaTemplate = kafkaTemplate;
		this.consumerIdempotencyStore = consumerIdempotencyStore;
		this.compraPersistenceService = compraPersistenceService;
		this.dlqTopic = dlqTopic;
		this.topicCriada = topicCriada;
		this.reprocessGroup = reprocessGroup;
	}

	public DlqReprocessResult reprocessar(int maxMessages) {
		List<String> keys = new ArrayList<>();
		int reprocessed = 0;

		try (Consumer<String, CompraEvent> consumer = consumerFactory.createConsumer(
				reprocessGroup,
				"reprocess-" + UUID.randomUUID())) {
			consumer.subscribe(List.of(dlqTopic));

			while (reprocessed < maxMessages) {
				ConsumerRecords<String, CompraEvent> records = consumer.poll(POLL_TIMEOUT);
				if (records.isEmpty()) {
					break;
				}
				for (ConsumerRecord<String, CompraEvent> record : records) {
					if (reprocessed >= maxMessages) {
						break;
					}
					if (!processarRegistro(record, keys)) {
						continue;
					}
					reprocessed++;
				}
				consumer.commitSync();
			}

			Long remaining = contarRestantes(consumer);
			return new DlqReprocessResult(reprocessed, keys, remaining);
		}
	}

	private boolean processarRegistro(ConsumerRecord<String, CompraEvent> record, List<String> keys) {
		CompraEvent event = record.value();
		if (event == null) {
			log.warn("DLT reprocess: payload nulo; offset avançado sem republicar");
			return false;
		}

		String headerCorr = headerAsString(record.headers().lastHeader(KafkaConstants.CORRELATION_HEADER));
		String correlationId = CorrelationSupport.resolveOrCreate(
				CorrelationSupport.fromHeaders(headerCorr, event.correlationId()));
		String key = event.idempotencyKey();

		boolean redisRemovida = consumerIdempotencyStore.delete(key);
		compraPersistenceService.marcarReprocessando(event, correlationId);

		CompraEvent republicado = new CompraEvent(
				event.idempotencyKey(),
				event.produtoId(),
				event.quantidade(),
				event.clienteId(),
				correlationId);
		ProducerRecord<String, CompraEvent> out = new ProducerRecord<>(topicCriada, key, republicado);
		CorrelationSupport.applyToRecord(out, correlationId);
		kafkaTemplate.send(out);

		keys.add(key);
		log.info(
				"DLT reprocess: key={}, redisConsumerKeyRemovida={}, correlationId={}",
				key,
				redisRemovida,
				correlationId);
		return true;
	}

	private Long contarRestantes(Consumer<String, CompraEvent> consumer) {
		Set<TopicPartition> assignment = consumer.assignment();
		if (assignment.isEmpty()) {
			return 0L;
		}
		Map<TopicPartition, Long> end = consumer.endOffsets(assignment);
		long remaining = 0L;
		for (TopicPartition tp : assignment) {
			remaining += Math.max(0L, end.getOrDefault(tp, 0L) - consumer.position(tp));
		}
		return remaining;
	}

	private String headerAsString(Header header) {
		if (header == null || header.value() == null) {
			return null;
		}
		return new String(header.value(), StandardCharsets.UTF_8);
	}

	public record DlqReprocessResult(int reprocessed, List<String> idempotencyKeys, Long remainingInDlq) {
	}
}
