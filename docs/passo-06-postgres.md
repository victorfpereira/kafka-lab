# Passo 6 — Postgres de domínio (`Compra`)

Equivalente ao passo 8 do rabbitmq-lab — **sem outbox** (próximo passo).

## O que foi feito

1. **Entidade `Compra`** (JPA) — tabela `compra`, unique em `idempotency_key`
2. **Statuses:** `RECEBIDA` → `PROCESSADA` | `FALHA`
3. **`CompraPersistenceService`** — `registrarRecebida` / `marcarProcessada` / `marcarFalhada`
4. **Producer:** grava `RECEBIDA`, publica Kafka, Redis idempotência; `GET /compras/{key}` lê **Postgres** (`CompraView`)
5. **Consumer:** sucesso → `PROCESSADA` + Redis; retries esgotados → `CompraFalhadaRecoverer` marca `FALHA` e envia ao DLT
6. Auto-config JPA/DataSource ligada; health `db` habilitado; compose já tinha Postgres

## Decisões

| Decisão | Por quê |
| --- | --- |
| `ddl-auto: update` | Lab incremental; Flyway/Liquibase seria disciplina de produção (**YAGNI**). |
| Sem máquina de estados rígida | Upsert simples de status; transitions “corretas” ficam para depois se doer. (**KISS**) |
| Sem `REPROCESSANDO` ainda | Só faz sentido com admin de reprocess DLT. (**YAGNI**) |
| Publish ainda no request HTTP | Outbox é o passo seguinte; documentamos o risco (RECEBIDA sem mensagem se crash entre insert e publish). |
| Redis continua só idempotência | Postgres = verdade do domínio; Redis = atalho publish/consume. (**SRP**) |
| FALHA no recoverer (não só no DLT listener) | Paridade com rabbit: marca falha **antes**/junto do destino morto. |

## Alternativas descartadas

| Alternativa | Por que não |
| --- | --- |
| Flyway desde já | Schema mínimo e mutável no lab. |
| GET ainda no Redis | Redis pode expirar (TTL); domínio precisa sobreviver. |
| Outbox neste mesmo passo | Escopo explícito do próximo incremento. |

## Smoke

```bash
docker compose up -d   # kafka + redis + postgres
# apps...

curl -si -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-pg-1" \
  -d '{"idempotencyKey":"compra-pg-1","produtoId":"SKU-1","quantidade":1,"clienteId":"cli-9"}'

curl -s http://localhost:8080/compras/compra-pg-1
# status PROCESSADA após o consumer

curl -si -X POST http://localhost:8080/compras/demo/falha
# status FALHA após retries → DLT
```

## Próximo

**Transactional outbox** — não publicar no broker dentro do request HTTP.
