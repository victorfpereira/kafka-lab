package br.com.eurekacode.kafkalab.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class DomainEntitiesTest {

	@Test
	void compraAcessoresELifecycle() {
		Compra compra = new Compra();
		compra.setIdempotencyKey("k1");
		compra.setProdutoId("SKU");
		compra.setQuantidade(2);
		compra.setClienteId("cli");
		compra.setStatus(CompraStatus.RECEBIDA);
		compra.setCorrelationId("corr");
		compra.onCreate();
		assertThat(compra.getCreatedAt()).isNotNull();
		assertThat(compra.getUpdatedAt()).isNotNull();
		Instant created = compra.getCreatedAt();
		compra.onUpdate();
		assertThat(compra.getUpdatedAt()).isAfterOrEqualTo(created);
		assertThat(compra.getId()).isNull();
		assertThat(compra.getIdempotencyKey()).isEqualTo("k1");
		assertThat(compra.getProdutoId()).isEqualTo("SKU");
		assertThat(compra.getQuantidade()).isEqualTo(2);
		assertThat(compra.getClienteId()).isEqualTo("cli");
		assertThat(compra.getStatus()).isEqualTo(CompraStatus.RECEBIDA);
		assertThat(compra.getCorrelationId()).isEqualTo("corr");
		assertThat(CompraStatus.values()).contains(CompraStatus.REPROCESSANDO);
	}

	@Test
	void outboxMessageAcessores() {
		OutboxMessage msg = new OutboxMessage();
		msg.setIdempotencyKey("k1");
		msg.setTopic("compra.criada");
		msg.setPayload("{}");
		msg.setCorrelationId("corr");
		msg.setStatus(OutboxStatus.PENDING);
		msg.setClaimedBy("inst");
		msg.setClaimedAt(Instant.now());
		msg.setSentAt(Instant.now());
		msg.onCreate();
		assertThat(msg.getCreatedAt()).isNotNull();
		assertThat(msg.getId()).isNull();
		assertThat(msg.getIdempotencyKey()).isEqualTo("k1");
		assertThat(msg.getTopic()).isEqualTo("compra.criada");
		assertThat(msg.getPayload()).isEqualTo("{}");
		assertThat(msg.getCorrelationId()).isEqualTo("corr");
		assertThat(msg.getStatus()).isEqualTo(OutboxStatus.PENDING);
		assertThat(msg.getClaimedBy()).isEqualTo("inst");
		assertThat(msg.getClaimedAt()).isNotNull();
		assertThat(msg.getSentAt()).isNotNull();
		assertThat(OutboxStatus.values()).contains(OutboxStatus.SENT);
	}
}
