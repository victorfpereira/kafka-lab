package br.com.eurekacode.kafkalab.consumer.config;

import br.com.eurekacode.kafkalab.consumer.kafka.CompraFalhadaRecoverer;
import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Retry no listener + {@link CompraFalhadaRecoverer} (FALHA + DLT) após esgotar tentativas.
 * DLT sem listener contínuo — estaciona até reprocess admin ou retention ({@code compra.dlq-ttl}).
 */
@Configuration
public class ConsumerKafkaErrorConfig {

	@Bean
	NewTopic compraCriadaTopic() {
		return TopicBuilder.name(KafkaTopics.COMPRA_CRIADA).partitions(1).replicas(1).build();
	}

	@Bean
	NewTopic compraDlqTopic(@Value("${compra.dlq-ttl:24h}") Duration dlqTtl) {
		TopicBuilder builder = TopicBuilder.name(KafkaTopics.COMPRA_DLQ).partitions(1).replicas(1);
		if (!dlqTtl.isZero() && !dlqTtl.isNegative()) {
			Map<String, String> configs = new HashMap<>();
			configs.put(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(dlqTtl.toMillis()));
			builder.configs(configs);
		}
		return builder.build();
	}

	@Bean
	NewTopic compraTopicCriada() {
		return TopicBuilder.name(KafkaTopics.TOPIC_CRIADA).partitions(1).replicas(1).build();
	}

	@Bean
	NewTopic compraTopicCancelada() {
		return TopicBuilder.name(KafkaTopics.TOPIC_CANCELADA).partitions(1).replicas(1).build();
	}

	@Bean
	NewTopic compraFanoutTopic() {
		return TopicBuilder.name(KafkaTopics.FANOUT).partitions(1).replicas(1).build();
	}

	@Bean
	@SuppressWarnings({ "rawtypes", "unchecked" })
	DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(KafkaTemplate<?, ?> kafkaTemplate) {
		return new DeadLetterPublishingRecoverer(
				(KafkaTemplate) kafkaTemplate,
				(record, ex) -> new TopicPartition(KafkaTopics.COMPRA_DLQ, record.partition()));
	}

	@Bean
	DefaultErrorHandler kafkaErrorHandler(
			CompraFalhadaRecoverer compraFalhadaRecoverer,
			@Value("${compra.retry.max-retries}") long maxRetries,
			@Value("${compra.retry.initial-interval-ms}") long initialIntervalMs,
			@Value("${compra.retry.multiplier}") double multiplier,
			@Value("${compra.retry.max-interval-ms}") long maxIntervalMs) {
		ExponentialBackOff backOff = new ExponentialBackOff(initialIntervalMs, multiplier);
		backOff.setMaxInterval(maxIntervalMs);
		backOff.setMaxAttempts(maxRetries);

		return new DefaultErrorHandler(compraFalhadaRecoverer, backOff);
	}
}
