# Passo 2 — Retry + DLT (Kafka)

## O que foi feito

1. **`DefaultErrorHandler` + `ExponentialBackOff`** no `consumer-worker`
   - Lê `compra.retry.*` (`max-retries`, `initial-interval-ms`, `multiplier`, `max-interval-ms`).
   - Após esgotar o backoff, `DeadLetterPublishingRecoverer` publica no tópico **`compra.dlq`**.

2. **Falha controlada**
   - Produto `SKU-FAIL` lança `IllegalStateException` **antes** de gravar Redis do consumer.
   - Assim a key não fica “processada” e o DLT fica livre para reprocess futuro.

3. **Demo no producer**
   - `POST /compras/demo/ok` → `SKU-1`
   - `POST /compras/demo/falha` → `SKU-FAIL` (mesmo caminho do POST normal, key aleatória)

4. **`CompraDlqListener`**
   - Só log + contador in-process para smoke/teste. Sem admin de reprocess neste passo.

5. **Testes**
   - `CompraConsumerDlqTest`: SKU-FAIL → chega no DLT, Redis consumer **não** marcado, sucesso não incrementa.
   - `CompraDemoControllerTest`: demo `/falha` responde `accepted` com `SKU-FAIL`.

## Nome do tópico: `compra.dlq` (não `compra.criada-dlt`)

| Opção | Por quê (não) |
| --- | --- |
| Sufixo padrão Spring (`compra.criada-dlt`) | Automático e idiomático no Spring Kafka, mas **quebra o vocabulário** do rabbitmq-lab (`compra.dlq`). |
| **`compra.dlq` (escolhido)** | Mesmo nome didático da DLQ Rabbit; recoverer aponta explicitamente para esse tópico. |

## DLT Kafka ≠ DLX/DLQ Rabbit

| | **Rabbit (rabbitmq-lab)** | **Kafka (este lab)** |
| --- | --- | --- |
| Mecanismo | Broker: fila com args `x-dead-letter-exchange` → DLX → DLQ | App: error handler **publica** em outro tópico |
| Quem decide o destino | Declaração da fila / exchange | `DeadLetterPublishingRecoverer` (código) |
| Retry | `RetryInterceptor` no listener container | `DefaultErrorHandler` + `BackOff` no consumer |
| Mensagem “morta” | Fica na **fila** `compra.dlq` até TTL/consume | Fica no **tópico** `compra.dlq` (log append-only) |
| ACK | NACK/`RejectAndDontRequeue` após recover | Offset commitado após recoverer publicar no DLT |

Em resumo: no Rabbit a DLQ é **topologia do broker**; no Kafka o DLT é **outro tópico alimentado pela aplicação** (ou por políticas de cluster, que não usamos aqui — **YAGNI**).

## Decisões

| Decisão | Por quê |
| --- | --- |
| `ExponentialBackOff` (não só Fixed) | O YAML já tinha `multiplier` / `max-interval`; reutilizar evita config morta (**DRY**). |
| Falha **antes** do Redis | Idempotência marca sucesso; falha não deve “engolir” reprocess (**KISS** + correção). |
| Listener no DLT só loga | Reprocess admin = passo futuro (como passo 9 do rabbit). (**YAGNI**) |
| Sem outbox / Postgres FALHA | Fora do escopo; rabbit grava FALHA no recoverer porque já tinha domínio. |

## Alternativas descartadas

| Alternativa | Por que não |
| --- | --- |
| Retry no producer (`retries` do client Kafka) | Não substitui falha de **negócio** no listener. |
| `SeekToCurrentErrorHandler` legado | API antiga; Boot 4 / Spring Kafka moderno usa `DefaultErrorHandler`. |
| Bloquear partição com retry infinito | Travaria o consumer group; lab precisa de teto + DLT. |
| Reprocess HTTP da DLT agora | Escopo do passo 2 é só ver a mensagem chegar lá. |

## Smoke

```bash
# consumer + producer no ar (ver README)
curl -si -X POST http://localhost:8080/compras/demo/falha

# log do consumer: retries + "Mensagem no DLT compra.dlq"
# Redis: NÃO deve existir idempotency:consumer:fail-*
```

## Próximo (passo 3)

Sugestão alinhada ao rabbit: **Postgres de domínio** (`Compra` + status) e/ou correlation mais rico — ainda sem outbox completo, a menos que o índice do lab priorize outbox depois do domínio.
