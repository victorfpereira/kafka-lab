package br.com.eurekacode.kafkalab.kafka;

/**
 * Nomes canônicos dos tópicos do lab. Equivalente didático às filas/exchanges do rabbitmq-lab.
 */
public final class KafkaTopics {

	public static final String COMPRA_CRIADA = "compra.criada";
	public static final String COMPRA_CANCELADA = "compra.cancelada";
	public static final String COMPRA_DLQ = "compra.dlq";

	private KafkaTopics() {
	}
}
