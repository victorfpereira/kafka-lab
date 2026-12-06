# Passo 10 — Reprocess DLT + TTL (retention)

Equivalente ao passo 9 do rabbitmq-lab (TTL + reprocess DLQ).

## O que foi feito

1. **Sem listener contínuo** em `compra.dlq` — mensagem estaciona (antes havia `CompraDlqListener` só para contador).
2. **`POST /admin/dlq/reprocess?max=N`** no consumer-worker (:8081):
   - poll no group `kafkalab-dlq-reprocess`
   - limpa Redis `idempotency:consumer:*`
   - marca `REPROCESSANDO` no Postgres
   - republica em `compra.criada`
3. **TTL didático:** `compra.dlq-ttl` (default `24h`) → config `retention.ms` no `NewTopic` da DLT.

## Kafka vs Rabbit (TTL)

| | RabbitMQ | Kafka (este lab) |
| --- | --- | --- |
| Mecanismo | `x-message-ttl` na **fila** DLQ | `retention.ms` no **tópico** `compra.dlq` |
| Efeito | Mensagem expira e é descartada | Segmentos antigos são deletados pelo broker |
| Mudança em recurso existente | Pode dar `PRECONDITION_FAILED` | `NewTopic` só aplica na **criação**; alter configs depois |

## Decisões

| Decisão | Por quê |
| --- | --- |
| Remover listener DLT | Sem estacionamento não há o que reprocessar (offsets avançam). (**KISS**) |
| Group dedicado ao admin | Não compete com o consumer principal; offsets do reprocess são independentes. |
| Sem claim na DLT | Admin lab single-caller. (**YAGNI**) |
| Status `REPROCESSANDO` | Visibilidade operacional entre FALHA e novo PROCESSADA. |

## Smoke

```bash
curl -si -X POST http://localhost:8080/compras/demo/falha
# após retries → FALHA + mensagem em compra.dlq

# Sync: poll Kafka até 2s por rodada; responde 200 + JSON (não fica em background).
# Evite só `curl -s` (esconde progresso e parece travado). Preferir -i ou -w:
curl -si -u lab:lab -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
# HTTP/1.1 200
# {"reprocessed":N,"idempotencyKeys":["..."],"remainingInDlq":N}
# se ainda for SKU-FAIL, falha de novo; use payload válido na DLT para sucesso
```

## Próximo

Outbox claim/lock (multi-publisher).
