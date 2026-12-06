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

curl -si -u lab:lab -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
# HTTP/1.1 200
# {"reprocessed":N,"idempotencyKeys":["..."],"remainingInDlq":N}
# se ainda for SKU-FAIL, falha de novo; use payload válido na DLT para sucesso
```

## Como ler o curl e a resposta

O admin é **síncrono**: a request HTTP só termina depois do poll Kafka, limpeza Redis, `REPROCESSANDO` e republicação. Não há job em background.

| Parte | Função |
| --- | --- |
| `-s` | Silent: esconde o progress meter do curl. Sozinho parece “travado” nos ~2s de espera. |
| `-i` | Inclui headers HTTP na saída (`HTTP/1.1 200`, `Content-Type`, …). |
| `-si` | Combina silent + headers — quieto, mas ainda mostra status/headers + body. |
| `-w "\n%{http_code}\n"` | Alternativa a `-i`: imprime só o código no final (útil em scripts). |
| `-u lab:lab` | HTTP Basic (passo 13). Sem isso → `401`. |
| `-X POST` | Método HTTP; o endpoint só aceita POST. |
| `--max-time 10` | Aborta o curl no cliente se a request passar de N segundos (rede/app travada). Opcional no smoke; útil para diagnóstico. |
| `?max=10` | Teto de mensagens a reprocessar nesta chamada (1–100; default 10). |

Por que ~**2s** de espera mesmo com poucas mensagens? O service faz `consumer.poll(Duration.ofSeconds(2))` (join do group + leitura). Poll vazio encerra o loop e devolve o JSON — não fica pendurado para sempre.

Body JSON (`200`):

| Campo | Significado |
| --- | --- |
| `reprocessed` | Quantas mensagens da DLT foram de fato republicadas em `compra.criada`. |
| `idempotencyKeys` | Keys dessas mensagens (as mesmas usadas no Redis/Postgres). |
| `remainingInDlq` | Estimativa do que ainda resta no tópico após o commit desta rodada (`endOffsets − position`). |

Auth Basic: detalhes em [`passo-13-auth-admin-dlq.md`](passo-13-auth-admin-dlq.md).

## Próximo

Outbox claim/lock (multi-publisher).
