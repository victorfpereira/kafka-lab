package br.com.eurekacode.kafkalab.producer.config;

import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OutboxPublisherConfig {

	@Bean
	String outboxInstanceId(@Value("${compra.outbox.instance-id:}") String configured) {
		if (configured != null && !configured.isBlank()) {
			return configured.trim();
		}
		String host = System.getenv().getOrDefault("COMPUTERNAME",
				System.getenv().getOrDefault("HOSTNAME", "local"));
		return host + "-" + UUID.randomUUID().toString().substring(0, 8);
	}
}
