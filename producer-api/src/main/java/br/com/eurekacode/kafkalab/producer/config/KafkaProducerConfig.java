package br.com.eurekacode.kafkalab.producer.config;

import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaProducerConfig {

	@Bean
	NewTopic compraCriadaTopic() {
		return TopicBuilder.name(KafkaTopics.COMPRA_CRIADA).partitions(1).replicas(1).build();
	}

	@Bean
	NewTopic compraCanceladaTopic() {
		return TopicBuilder.name(KafkaTopics.COMPRA_CANCELADA).partitions(1).replicas(1).build();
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
}
