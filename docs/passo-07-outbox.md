# Passo 7 — Transactional outbox

Equivalente ao passo 11 do rabbitmq-lab.

## Problema

No passo 6 o POST gravava `RECEBIDA` e **publicava no Kafka no mesmo request**. Crash entre o commit e o `send` = compra no banco sem mensagem. Publish antes do commit = mensagem órfã se o commit falhar.

## Solução

1. **TX única:** `compra=RECEBIDA` + `outbox=PENDING` (payload JSON + tópico)
2. Request HTTP responde `accepted` **sem** tocar no broker
3. `OutboxPublisher` (`@Scheduled`) lê PENDING → publica `CompraEvent` em `compra.criada` → marca `SENT`

## Por que outbox

| Sem outbox | Com outbox |
| --- | --- |
| Consistência eventual “na sorte” entre DB e broker | Intenção de publish no mesmo commit do negócio |
| Retry do HTTP pode duplicar publish | Idempotência + unique em `outbox.idempotency_key` |
| Diffícil reprocessar “nunca publicado” | PENDING visível no Postgres |

## Decisões

| Decisão | Por quê |
| --- | --- |
| Sem claim/lock / `PROCESSING` | Crash entre publish e `SENT` pode republicar; consumer Redis absorve. (**YAGNI**) |
| Um scheduler por processo | Lab single-instance; frota concorrente pediria lease/FOR UPDATE SKIP LOCKED. |
| Coluna `topic` (não exchange+routing) | Modelo Kafka; um destino por linha. |
| Payload = `CompraRequest` JSON | Reconstrói `CompraEvent` no publisher (correlation da coluna). |
| Demos topic/fanout **publicam direto** | Atalho didático dos passos 3–4; só `POST /compras` (e demos ok/falha) usam outbox. |
| `ddl-auto: update` | Continua lab; Flyway fica para produção. |

## Alternativas descartadas

| Alternativa | Por que não |
| --- | --- |
| CDC / Debezium | Infra e curva maiores que o lab. |
| 2PC / XA com Kafka | Complexidade desproporcional. |
| Outbox nos demos topic/fanout | Poluiria o atalho; documentado como exceção. |

## Smoke

```bash
docker compose up -d
# apps...

curl -si -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-outbox-1" \
  -d '{"idempotencyKey":"compra-outbox-1","produtoId":"SKU-1","quantidade":1,"clienteId":"cli-9"}'

docker exec -it kafkalab-postgres psql -U kafkalab -d kafkalab \
  -c "SELECT id, idempotency_key, topic, status, sent_at FROM outbox ORDER BY id DESC LIMIT 5;"
# PENDING → SENT em ~1s (poll-interval)

curl -s http://localhost:8080/compras/compra-outbox-1
```

## Próximo

Feito em [`passo-08-observabilidade.md`](passo-08-observabilidade.md) + [`passo-09-ci.md`](passo-09-ci.md).
