package br.com.eurekacode.kafkalab.domain;

public enum CompraStatus {
	/** Aceita no producer; ainda não consumida com sucesso. */
	RECEBIDA,
	PROCESSADA,
	FALHA
}
