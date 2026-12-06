package br.com.eurekacode.kafkalab.consumer.service;

import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

/**
 * Contadores in-process para demos topic/fanout nos testes.
 */
@Component
public class DemoEventCounter {

	private final AtomicInteger topicCriada = new AtomicInteger();
	private final AtomicInteger topicCancelada = new AtomicInteger();
	private final AtomicInteger topicAudit = new AtomicInteger();
	private final AtomicInteger fanoutEmail = new AtomicInteger();
	private final AtomicInteger fanoutSms = new AtomicInteger();

	public int incrementTopicCriada() {
		return topicCriada.incrementAndGet();
	}

	public int getTopicCriada() {
		return topicCriada.get();
	}

	public int incrementTopicCancelada() {
		return topicCancelada.incrementAndGet();
	}

	public int getTopicCancelada() {
		return topicCancelada.get();
	}

	public int incrementTopicAudit() {
		return topicAudit.incrementAndGet();
	}

	public int getTopicAudit() {
		return topicAudit.get();
	}

	public int incrementFanoutEmail() {
		return fanoutEmail.incrementAndGet();
	}

	public int getFanoutEmail() {
		return fanoutEmail.get();
	}

	public int incrementFanoutSms() {
		return fanoutSms.incrementAndGet();
	}

	public int getFanoutSms() {
		return fanoutSms.get();
	}
}
