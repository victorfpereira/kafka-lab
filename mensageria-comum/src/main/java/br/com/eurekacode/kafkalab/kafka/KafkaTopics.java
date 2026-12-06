package br.com.eurekacode.kafkalab.kafka;

/**
 * Nomes canônicos dos tópicos do lab.
 * <p>
 * Fluxo principal: {@link #COMPRA_CRIADA} + {@link #COMPRA_DLQ}.<br>
 * Demo "topic" (passo 3): tópicos por tipo de evento + audit multi-tópico.<br>
 * Demo "fanout" (passo 4): um tópico + vários consumer groups.
 */
public final class KafkaTopics {

	public static final String COMPRA_CRIADA = "compra.criada";
	public static final String COMPRA_CANCELADA = "compra.cancelada";
	public static final String COMPRA_DLQ = "compra.dlq";

	/** Equivalente didático às filas compra.topic.* do rabbitmq-lab. */
	public static final String TOPIC_CRIADA = "compra.topic.criada";
	public static final String TOPIC_CANCELADA = "compra.topic.cancelada";

	/** Broadcast: um publish, N consumer groups (email/sms). */
	public static final String FANOUT = "compra.fanout";

	private KafkaTopics() {
	}
}
