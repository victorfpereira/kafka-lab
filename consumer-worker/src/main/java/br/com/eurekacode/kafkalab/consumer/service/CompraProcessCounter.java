package br.com.eurekacode.kafkalab.consumer.service;

import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

/**
 * Contador in-process só para provar idempotência nos testes do passo 1 (sem Postgres ainda).
 */
@Component
public class CompraProcessCounter {

	private final AtomicInteger processados = new AtomicInteger();

	public int incrementAndGet() {
		return processados.incrementAndGet();
	}

	public int get() {
		return processados.get();
	}
}
