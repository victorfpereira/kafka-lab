# Evolução do Kafka Lab (Spring Boot + Kafka)

Guia incremental do que construímos em `c:\projetos\testesx\kafka-lab`: conceitos, ordem das mudanças e decisões.

Espelho didático do [rabbitmq-lab](https://github.com/victorfpereira/rabbitmq-lab), com **Kafka** no lugar de RabbitMQ.

Operação (subir, smoke, links): ver [`README.md`](../README.md).

---

## 1. Objetivo

Aprender mensageria com **Kafka** em Java/Spring Boot, partindo de um fluxo simples de compra até:

- publicação e consumo desacoplados (dois processos)
- idempotência persistente (Redis)
- retry + DLT (próximos passos)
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

### Passo 2 — Retry + DLT *(pendente)*

Consumer com retries limitados e tópico morto `compra.dlq` / DLT Spring Kafka.

### Passos seguintes *(pendente)*

Postgres de domínio, outbox, correlation/OTel ponta a ponta, métricas/dashboard, Testcontainers nos fluxos reais, CI.

---

## 4. Mapa rápido do estado atual

```text
POST /compras
    → Redis (idempotência producer)
    → Kafka topic compra.criada
    → consumer → Redis (idempotência consumer) + log

GET /compras/{key} → lê cache Redis do producer (sem Postgres ainda)
```
