package br.com.eurekacode.kafkalab.kafka;

/**
 * Nomes canônicos dos tópicos do lab.
 * {@link #COMPRA_DLQ} é o Dead Letter Topic — nome alinhado ao rabbitmq-lab ({@code compra.dlq}),
 * não o sufixo padrão do Spring Kafka ({@code <topic>-dlt}).
 */
public final class KafkaTopics {

	public static final String COMPRA_CRIADA = "compra.criada";
	public static final String COMPRA_CANCELADA = "compra.cancelada";
	public static final String COMPRA_DLQ = "compra.dlq";

	private KafkaTopics() {
	}
}
