# Evolução do Kafka Lab (Spring Boot + Kafka)

Guia incremental do que construímos em `c:\projetos\testesx\kafka-lab`: conceitos, ordem das mudanças e decisões.

Espelho didático do [rabbitmq-lab](https://github.com/victorfpereira/rabbitmq-lab), com **Kafka** no lugar de RabbitMQ.

Operação (subir, smoke, links) e comparação curta **Kafka vs Rabbit**: ver [`README.md`](../README.md).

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
| **OTLP** | Protocolo para exportar spans (aqui → Jaeger). |
| **Outbox** | Tabela de intenção de publish (`PENDING` → `SENT`) na mesma TX do domínio. |

Fluxo mental deste lab: **HTTP → TX (compra+outbox) → Publisher → Topic → Consumer**.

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

### Passo 6 — Postgres de domínio

Detalhes: [`docs/passo-06-postgres.md`](passo-06-postgres.md).

- Tabela `compra` (`RECEBIDA` / `PROCESSADA` / `FALHA`)
- GET lê Postgres; Redis só idempotência
- `ddl-auto: update` (lab)

### Passo 7 — Transactional outbox

Detalhes: [`docs/passo-07-outbox.md`](passo-07-outbox.md).

- TX: `compra RECEBIDA` + `outbox PENDING`
- `OutboxPublisher` → Kafka → `SENT`
- Sem claim/lock; demos topic/fanout continuam publish direto

### Passo 8 — Observabilidade

Detalhes: [`docs/passo-08-observabilidade.md`](passo-08-observabilidade.md).

- OTel traces → Jaeger; metrics OTLP **off**
- Contadores producer/consumer/outbox + gauges Postgres
- Prometheus scrape + Grafana dashboard *Kafka Lab*

### Passo 9 — CI GitHub Actions

Detalhes: [`docs/passo-09-ci.md`](passo-09-ci.md).

- `.github/workflows/ci.yml` — Maven test + Testcontainers

### Passo 10 — Reprocess DLT + TTL

Detalhes: [`docs/passo-10-dlt-reprocess-ttl.md`](passo-10-dlt-reprocess-ttl.md).

- `POST /admin/dlq/reprocess` limpa Redis + `REPROCESSANDO` + republica
- `compra.dlq-ttl` → `retention.ms` (≠ Rabbit `x-message-ttl`)

### Passo 11 — Outbox claim/lock

Detalhes: [`docs/passo-11-outbox-claim.md`](passo-11-outbox-claim.md).

- `FOR UPDATE SKIP LOCKED` + `claimed_at` / `claimed_by` + lease

### Passo 12 — Flyway

Detalhes: [`docs/passo-12-flyway.md`](passo-12-flyway.md).

- `ddl-auto: validate` + `V1__compra_outbox.sql`

### Passo 13 — Auth admin DLQ

Detalhes: [`docs/passo-13-auth-admin-dlq.md`](passo-13-auth-admin-dlq.md).

- HTTP Basic (`lab`/`lab`) só em `/admin/**`

### Cobertura

Detalhes: [`docs/cobertura-testes.md`](cobertura-testes.md).

- Unitários JUnit 5 + Mockito; ITs Spring/Testcontainers/EmbeddedKafka; JaCoCo por módulo

---

## 4. Mapa rápido do estado atual

```text
POST /compras  (ou /demo/ok|/falha)
    → TX: compra RECEBIDA + outbox PENDING
    → OutboxPublisher (@Scheduled) → compra.criada → SENT
    → consumer → PROCESSADA | retries → FALHA + compra.dlq
    → OTel → Jaeger · /actuator/prometheus → Grafana

POST /compras/demo/topic/*|/fanout → publish direto (atalho)

GET /compras/{key} → Postgres (CompraView)
POST /admin/dlq/reprocess → consumer :8081
CI → GitHub Actions (JDK 21 + Testcontainers)
```
