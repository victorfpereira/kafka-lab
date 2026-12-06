# Passo 1 — Fluxo Compra + idempotência Redis

## O que foi feito

1. **API de compra** no `producer-api`
   - `POST /compras` valida o body, resolve `idempotencyKey` (body ou header `Idempotency-Key`) e `X-Correlation-Id`.
   - Primeira aceitação → `202 accepted` + publish no tópico `compra.criada`.
   - Reenvio da mesma chave → `200 already_processed` **sem** republicar.
   - `GET /compras/{idempotencyKey}` devolve a resposta cacheada no Redis do producer.

2. **Consumer** no `consumer-worker`
   - `@KafkaListener` em `compra.criada`.
   - Se `idempotency:consumer:{key}` já existe → ignora.
   - Senão processa (log) e grava o marcador Redis.

3. **Store compartilhado** em `mensageria-comum`
   - `IdempotencyStore` + `RedisIdempotencyStore` (`SET NX` + TTL).
   - Prefixos separados: `idempotency:producer:` vs `idempotency:consumer:`.

4. **Testes**
   - Producer: MockMvc + EmbeddedKafka + Redis Testcontainers (duplo POST + GET).
   - Consumer: duas publicações da mesma key → contador de processamento = 1.

## Decisões tomadas

| Decisão | Por quê |
| --- | --- |
| **Redis já no passo 1** (no rabbitmq-lab a memória veio antes) | O scaffold Kafka já era multi-módulo com Redis no compose. Repetir store em memória seria desperdício (**YAGNI** inverso: pular o atalho descartável). |
| **Prefixos producer/consumer separados** | Evita colisão semântica: producer guarda JSON da resposta HTTP; consumer só precisa de flag. Mesma chave de negócio, papéis diferentes (**SRP** no desenho das keys). |
| **Publish direto no POST** (sem outbox) | Outbox é passo futuro. Aqui o objetivo é ver o pipeline HTTP → Kafka → listener. (**YAGNI**) |
| **GET lê Redis, não Postgres** | Ainda não há entidade `Compra`. O cache do producer basta para smoke/consulta didática. (**YAGNI**) |
| **Interface `IdempotencyStore` + impl Redis** | Permite trocar a impl nos testes se precisar; apps dependem da abstração (**DIP** leve, sem over-engineering). |
| **`CompraProcessCounter` no consumer** | Sem Postgres, precisávamos de um sinal observável nos testes de que o efeito rodou uma vez. Contador in-process é o menor gancho (**KISS**). |
| **JPA/DataSource continuam excluídos no YAML** | Deps ficam no POM (próximos passos), mas o boot do passo 1 não exige Postgres no ar. Redis sim. |

## Alternativas descartadas

| Alternativa | Por que não |
| --- | --- |
| Idempotência só em `ConcurrentHashMap` | Morre no restart; o lab já tem Redis no compose. |
| Um único prefixo Redis para os dois lados | Mistura payload HTTP com flag de consume; dificulta inspeção e limpeza seletiva. |
| Persistência Postgres neste passo | Escopo explícito do passo 2+; aumentaria compose obrigatório e superfície de falha. |
| Claim atômico (`putIfAbsent` antes do publish) | Mais correto sob corrida, mas o rabbitmq-lab ensina o padrão check → efeito → mark; mantemos paridade didática. Corrida rara no lab single-thread de smoke. |
| Autenticação / multi-tenant | Fora das premissas do lab. |

## Como inspecionar

```bash
docker compose up -d
# apps: consumer depois producer (ver README)

redis-cli KEYS 'idempotency:*'
redis-cli GET idempotency:producer:compra-1
redis-cli GET idempotency:consumer:compra-1
```

## O que fica para o passo 2

- Retry limitado no consumer
- Dead Letter Topic (`compra.dlq` / DLT Spring Kafka)
- Falha controlada (ex.: produto `SKU-FAIL`) para exercitar o caminho de erro
- (Ainda sem outbox / Postgres de domínio completo)
