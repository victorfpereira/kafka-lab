# Passo 11 — Outbox claim / lock

Evita dois `OutboxPublisher` (duas JVMs) publicarem a mesma linha PENDING ao mesmo tempo.

## Mecanismo escolhido

**`SELECT … FOR UPDATE SKIP LOCKED`** + colunas `claimed_at` / `claimed_by`:

1. TX: trava até N linhas PENDING com `claimed_at IS NULL` **ou** lease expirado (`claimed_at < now - claim-lease`)
2. Preenche `claimed_at` + `claimed_by` (instance id)
3. Fora do claim (mesmo ciclo do scheduler): publica Kafka → `SENT` (limpa claim)

`SKIP LOCKED` = se outra TX já segura a linha, esta pula para a próxima (sem esperar).

## Por que não só status CLAIMED?

Manter `PENDING` + lease simplifica reclaim: crash entre claim e SENT não deixa status “órfão” — basta o lease expirar. Status continua `PENDING|SENT` nos gauges.

## Decisões

| Decisão | Por quê |
| --- | --- |
| Postgres `SKIP LOCKED` | Nativo, sem Redis lock extra. (**KISS**) |
| Lease `30s` default | Balanceia reclaim rápido vs publish lento. |
| `instance-id` configurável | Debug/ops; default host+uuid curto. |
| Republicação após crash | Idempotência do consumer absorve. |

## Alternativas descartadas

| Alternativa | Por que não |
| --- | --- |
| Advisory locks só | Menos explícito no schema; claim columns ajudam ops. |
| Kafka transactions + outbox | Outro modelo; fora do lab incremental. |

## Config

```yaml
compra.outbox.claim-lease: 30s
compra.outbox.instance-id: producer-1   # opcional
```

## Próximo

Flyway (schema versionado; desligar `ddl-auto: update`).
