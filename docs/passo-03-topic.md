# Passo 3 — Demo “topic” (roteamento por tópico)

## O que foi feito

1. **Dois tópicos de evento**
   - `compra.topic.criada`
   - `compra.topic.cancelada`

2. **Consumers**
   - `CompraTopicCriadaConsumer` / `CompraTopicCanceladaConsumer` — um group cada.
   - `CompraTopicAuditConsumer` — **mesmo** group `kafkalab-topic-audit` inscrito nos **dois** tópicos (equivalente didático ao binding `compra.*`).

3. **Demos no producer** (publish **direto**, sem Redis/outbox)
   - `POST /compras/demo/topic/criada`
   - `POST /compras/demo/topic/cancelada`

## Kafka ≠ exchange topic do AMQP

| | **Rabbit topic exchange** | **Este lab (Kafka)** |
| --- | --- | --- |
| Onde está o “padrão” | Binding na **exchange** (`compra.*`) | **Lista de tópicos** no `@KafkaListener` do audit |
| Quem escolhe o destino | Producer manda routing key; broker roteia | Producer escolhe o **nome do tópico** |
| Fila vs tópico | Cada binding → fila própria | Cada “fila” didática → tópico + consumer group |
| Wildcard | Nativo no broker (`#`, `*`) | Não há wildcard de tópico no broker; audit **subscreve explicitamente** |

**Decisão:** modelar “routing key → fila” como “tópico dedicado + consumer dedicado”, e o audit como multi-subscribe. Evita inventar um mini-router na app (**KISS** / **YAGNI**).

## Alternativas descartadas

| Alternativa | Por que não |
| --- | --- |
| Um único tópico + header `eventType` + filtro no listener | Funciona, mas esconde o paralelo com filas distintas do rabbit; filtros manuais são fáceis de errar. |
| Kafka Streams / KSQL para “pattern subscribe” | Overkill para o lab. |
| Compactação / várias partições por tipo | Fora do escopo didático deste passo. |

## Smoke

```bash
curl -si -X POST http://localhost:8080/compras/demo/topic/criada
curl -si -X POST http://localhost:8080/compras/demo/topic/cancelada
# logs: [TOPIC-CRIADA] / [TOPIC-CANCELADA] + [TOPIC-AUDIT] em ambos
```
