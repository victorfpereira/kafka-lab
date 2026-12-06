package br.com.eurekacode.kafkalab.domain;

public enum CompraStatus {
	/** Aceita no producer (mesma TX do outbox); ainda não consumida com sucesso. */
	RECEBIDA,
	PROCESSADA,
	FALHA,
	/** Admin DLT republicou; aguarda novo processamento. */
	REPROCESSANDO
}
