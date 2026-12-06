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
- demos de roteamento (topic) e broadcast (fanout)
- correlation, Postgres de domínio, outbox, OTel/Jaeger, Prometheus/Grafana, CI

---

## 2. Conceitos (glossário Kafka)

| Termo | O que é |
| --- | --- |
| **Broker / Kafka** | Cluster que recebe, persiste e entrega registros (mensagens). |
| **Topic** | Canal lógico de eventos (ex.: `compra.criada`). |
| **Partition** | Fatia do tópico; ordenação é por partição. |
| **Producer** | Quem **publica** (nossa API HTTP). |
| **Consumer** | Quem **consome** (`@KafkaListener`). |
| **Consumer group** | Grupo que reparte partições entre instâncias; groups distintos = cópias independentes do log. |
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

Detalhes: [`docs/passo-01-compra-idempotencia.md`](passo-01-compra-idempotencia.md).

### Passo 2 — Retry + DLT

Detalhes: [`docs/passo-02-retry-dlt.md`](passo-02-retry-dlt.md).

### Passo 3 — Demo topic (roteamento)

Detalhes: [`docs/passo-03-topic.md`](passo-03-topic.md).

- Tópicos `compra.topic.criada` / `compra.topic.cancelada`
- Audit multi-tópico ≈ binding `compra.*`
- Demos `/compras/demo/topic/criada` e `/cancelada`

### Passo 4 — Demo fanout (broadcast)

Detalhes: [`docs/passo-04-fanout.md`](passo-04-fanout.md).

- Tópico `compra.fanout` + groups email/sms
- Demo `/compras/demo/fanout`

### Passo 5 — Correlation id + health

Detalhes: [`docs/passo-05-correlation-health.md`](passo-05-correlation-health.md).

- `X-Correlation-Id` HTTP → header Kafka + payload → MDC no consumer
- `/actuator/health` + probes liveness/readiness nos dois apps

### Passo 6 — *(pendente)* Postgres de domínio

Entidade `Compra` + status; Redis só idempotência.

### Passos seguintes *(pendente)*

Outbox → obs/CI → reprocess DLT.

---

## 4. Mapa rápido do estado atual

```text
POST /compras  (ou /demo/ok|/falha)
    → Redis producer → compra.criada → consumer (+ DLT se SKU-FAIL)

POST /compras/demo/topic/criada|cancelada
    → compra.topic.* → especialista + audit

POST /compras/demo/fanout
    → compra.fanout → group email + group sms

GET /compras/{key} → cache Redis do producer
```
