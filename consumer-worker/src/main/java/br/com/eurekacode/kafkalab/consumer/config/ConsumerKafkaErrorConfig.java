package br.com.eurekacode.kafkalab.consumer.config;

import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Retry no listener + publicação no DLT {@code compra.dlq} após esgotar tentativas.
 * Boot registra o {@link DefaultErrorHandler} como {@code CommonErrorHandler} do container.
 */
@Configuration
public class ConsumerKafkaErrorConfig {

	@Bean
	NewTopic compraCriadaTopic() {
		return TopicBuilder.name(KafkaTopics.COMPRA_CRIADA).partitions(1).replicas(1).build();
	}

	@Bean
	NewTopic compraDlqTopic() {
		return TopicBuilder.name(KafkaTopics.COMPRA_DLQ).partitions(1).replicas(1).build();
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
	DefaultErrorHandler kafkaErrorHandler(
			KafkaTemplate<?, ?> kafkaTemplate,
			@Value("${compra.retry.max-retries}") long maxRetries,
			@Value("${compra.retry.initial-interval-ms}") long initialIntervalMs,
			@Value("${compra.retry.multiplier}") double multiplier,
			@Value("${compra.retry.max-interval-ms}") long maxIntervalMs) {
		@SuppressWarnings({ "rawtypes", "unchecked" })
		DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
				(KafkaTemplate) kafkaTemplate,
				(record, ex) -> new TopicPartition(KafkaTopics.COMPRA_DLQ, record.partition()));

		ExponentialBackOff backOff = new ExponentialBackOff(initialIntervalMs, multiplier);
		backOff.setMaxInterval(maxIntervalMs);
		// maxAttempts = tentativas do BackOff após a 1ª falha (paridade com compra.retry.max-retries)
		backOff.setMaxAttempts(maxRetries);

		return new DefaultErrorHandler(recoverer, backOff);
	}
}
