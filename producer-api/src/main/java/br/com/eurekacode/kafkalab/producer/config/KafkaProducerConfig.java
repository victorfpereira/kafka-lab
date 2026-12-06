package br.com.eurekacode.kafkalab.producer.config;

import br.com.eurekacode.kafkalab.kafka.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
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
}
