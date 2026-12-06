# Evolução do Kafka Lab (Spring Boot + Kafka)

Guia incremental do que construímos em `c:\projetos\testesx\kafka-lab`: conceitos, ordem das mudanças e decisões.

Espelho didático do [rabbitmq-lab](https://github.com/victorfpereira/rabbitmq-lab), com **Kafka** no lugar de RabbitMQ.

Operação (subir, smoke, links): ver [`README.md`](../README.md).

---

## 1. Objetivo

Aprender mensageria com **Kafka** em Java/Spring Boot, partindo de um fluxo simples de compra até:

- publicação e consumo desacoplados (dois processos)
- idempotência persistente (Redis)
- retry + DLT (`compra.dlq`)
- outbox, Postgres de domínio, OTel/Jaeger, Prometheus/Grafana, CI

---

## 2. Conceitos (glossário Kafka)

| Termo | O que é |
| --- | --- |
| **Broker / Kafka** | Cluster que recebe, persiste e entrega registros (mensagens). |
| **Topic** | Canal lógico de eventos (ex.: `compra.criada`). |
| **Partition** | Fatia do tópico; ordenação é por partição. |
| **Producer** | Quem **publica** (nossa API HTTP). |
| **Consumer** | Quem **consome** (`@KafkaListener`). |
| **Consumer group** | Grupo que reparte partições entre instâncias. |
| **Offset** | Posição do consumer no log da partição. |
| **Key** | Chave do registro (aqui = `idempotencyKey`) — afeta partição. |
| **Idempotência** | Mesma chave de negócio não gera efeito duplicado. |
| **DLT** | Dead Letter Topic — destino após falhas esgotadas (passo 2). |

Fluxo mental deste lab: **HTTP → Producer → Topic → Consumer**.

---

## 3. Linha do tempo

### Passo 0 — Scaffold multi-módulo

Parent Maven + `mensageria-comum` + `producer-api` + `consumer-worker`, compose com Kafka/Redis/Postgres e stubs de observabilidade.

### Passo 1 — Fluxo Compra + idempotência Redis

Detalhes e decisões: [`docs/passo-01-compra-idempotencia.md`](passo-01-compra-idempotencia.md).

- `POST /compras` / `GET /compras/{idempotencyKey}`
- Publish em `compra.criada` + `@KafkaListener`
- Redis: `idempotency:producer:*` (JSON da resposta) e `idempotency:consumer:*` (`"1"`)

### Passo 2 — Retry + DLT

Detalhes e decisões: [`docs/passo-02-retry-dlt.md`](passo-02-retry-dlt.md).

- `DefaultErrorHandler` + `ExponentialBackOff` + `DeadLetterPublishingRecoverer`
- Tópico morto **`compra.dlq`** (nome alinhado ao rabbit; ≠ sufixo `-dlt` padrão)
- `SKU-FAIL` + demos `/compras/demo/ok` e `/compras/demo/falha`

### Passo 3 — *(pendente)* Postgres de domínio

Entidade `Compra` + status; Redis continua só idempotência.

### Passos seguintes *(pendente)*

Outbox, correlation/OTel ponta a ponta, métricas/dashboard, reprocess DLT, CI.

---

## 4. Mapa rápido do estado atual

```text
POST /compras  (ou /compras/demo/ok|/falha)
    → Redis (idempotência producer)
    → Kafka topic compra.criada
    → consumer
         ├─ OK  → Redis consumer + log
         └─ SKU-FAIL → retries → compra.dlq (DLT)

GET /compras/{key} → lê cache Redis do producer (sem Postgres ainda)
```
