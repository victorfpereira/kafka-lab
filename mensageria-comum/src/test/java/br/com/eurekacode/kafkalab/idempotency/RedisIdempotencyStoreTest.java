package br.com.eurekacode.kafkalab.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

/**
 * Prova o contrato SET NX + prefixo sem depender de Docker.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RedisIdempotencyStoreTest {

	@Mock
	private StringRedisTemplate redis;

	@Mock
	private ValueOperations<String, String> values;

	private final Map<String, String> fake = new HashMap<>();

	@BeforeEach
	void setUp() {
		when(redis.opsForValue()).thenReturn(values);
		when(values.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenAnswer(inv -> {
			String key = inv.getArgument(0);
			String val = inv.getArgument(1);
			if (fake.containsKey(key)) {
				return false;
			}
			fake.put(key, val);
			return true;
		});
		when(values.get(anyString())).thenAnswer(inv -> fake.get(inv.getArgument(0)));
		when(redis.hasKey(anyString())).thenAnswer(inv -> fake.containsKey(inv.getArgument(0)));
	}

	@Test
	void putIfAbsentGravaUmaVezComPrefixo() {
		IdempotencyStore<Boolean> store = RedisIdempotencyStore.flag(
				redis,
				"idempotency:consumer:",
				Duration.ofHours(24));

		assertThat(store.putIfAbsent("compra-1", Boolean.TRUE)).isTrue();
		assertThat(store.putIfAbsent("compra-1", Boolean.TRUE)).isFalse();
		assertThat(store.alreadyExists("compra-1")).isTrue();
		assertThat(fake).containsEntry("idempotency:consumer:compra-1", "1");
	}
}
