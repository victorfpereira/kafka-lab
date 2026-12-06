package br.com.eurekacode.kafkalab.producer.config;

import br.com.eurekacode.kafkalab.dto.CompraResponse;
import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.idempotency.RedisIdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.json.JsonMapper;

@Configuration
public class ProducerIdempotencyConfig {

	@Bean
	IdempotencyStore<CompraResponse> producerIdempotencyStore(
			StringRedisTemplate stringRedisTemplate,
			JsonMapper jsonMapper,
			@Value("${compra.idempotency.ttl}") Duration ttl) {
		return RedisIdempotencyStore.json(
				stringRedisTemplate,
				KafkaConstants.REDIS_PRODUCER_PREFIX,
				ttl,
				jsonMapper,
				CompraResponse.class);
	}
}
