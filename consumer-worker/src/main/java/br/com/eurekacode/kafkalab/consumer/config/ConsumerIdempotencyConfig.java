package br.com.eurekacode.kafkalab.consumer.config;

import br.com.eurekacode.kafkalab.idempotency.IdempotencyStore;
import br.com.eurekacode.kafkalab.idempotency.RedisIdempotencyStore;
import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

@Configuration
public class ConsumerIdempotencyConfig {

	@Bean
	IdempotencyStore<Boolean> consumerIdempotencyStore(
			StringRedisTemplate stringRedisTemplate,
			@Value("${compra.idempotency.ttl}") Duration ttl) {
		return RedisIdempotencyStore.flag(
				stringRedisTemplate,
				KafkaConstants.REDIS_CONSUMER_PREFIX,
				ttl);
	}
}
