package br.com.eurekacode.kafkalab.consumer.service;

import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

/**
 * Contadores in-process para testes (sem Postgres ainda): sucessos e chegadas no DLT.
 */
@Component
public class CompraProcessCounter {

	private final AtomicInteger processados = new AtomicInteger();
	private final AtomicInteger enviadosDlq = new AtomicInteger();

	public int incrementAndGet() {
		return processados.incrementAndGet();
	}

	public int get() {
		return processados.get();
	}

	public int incrementDlqAndGet() {
		return enviadosDlq.incrementAndGet();
	}

	public int getDlq() {
		return enviadosDlq.get();
	}
}
