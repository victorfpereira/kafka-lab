# Kafka Lab

[![CI](https://github.com/victorfpereira/kafka-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/victorfpereira/kafka-lab/actions/workflows/ci.yml)

Laboratório incremental de **mensageria com Kafka** em Java — espelho didático do [rabbitmq-lab](https://github.com/victorfpereira/rabbitmq-lab).

Guia de estudo: [`docs/evolucao-mensageria.md`](docs/evolucao-mensageria.md).  
Cobertura / JaCoCo: [`docs/cobertura-testes.md`](docs/cobertura-testes.md).

## O que aprendi: Kafka vs Rabbit

Mesmo fluxo de negócio nos dois labs (`POST /compras` → outbox → processar → DLT). O que muda é o modelo do broker.

| No lab | Kafka (aqui) | RabbitMQ ([rabbitmq-lab](https://github.com/victorfpereira/rabbitmq-lab)) |
|--------|--------------|--------------------------------------------------------------------------|
| Entrega | **Tópico + partições**; consumer **group** reparte partições | **Exchange → fila**; binding decide quem recebe |
| Fan-out | Vários **groups** no mesmo tópico (cada um lê o log) | **Fanout exchange** ou várias filas no mesmo exchange |
| Progresso | **Offset** commitado por partição/group | **Ack** (ou nack/requeue) por mensagem |
| Falha | Retry Spring Kafka → tópico **DLT** (`compra.dlq`) | Retry + **DLX/DLQ** (`compra.dlq`) |
| TTL mortas | `retention.ms` no DLT | `x-message-ttl` na fila DLQ |

**Iguais nos dois:** idempotência Redis, Postgres de domínio, transactional outbox, reprocess admin da DLT/DLQ, OTel/Prometheus/Grafana, CI com Testcontainers.

**Quando escolher (pelo que o lab mostra):**
- **Rabbit** — filas de trabalho, roteamento AMQP (direct/topic/fanout), ack simples, UI de management.
- **Kafka** — log de eventos, replay/offset, escala por partição, vários consumers independentes no mesmo stream.

## Passos do lab (0–13 + cobertura)

| Passo | Tema | Doc |
|------:|------|-----|
| 0 | Scaffold multi-módulo (producer + consumer + comum) | [`evolucao-mensageria.md`](docs/evolucao-mensageria.md) |
| 1 | Compra + idempotência Redis | [`passo-01-compra-idempotencia.md`](docs/passo-01-compra-idempotencia.md) |
| 2 | Retry + DLT `compra.dlq` | [`passo-02-retry-dlt.md`](docs/passo-02-retry-dlt.md) |
| 3–4 | Topic / fanout demos | [`passo-03-topic.md`](docs/passo-03-topic.md) · [`passo-04-fanout.md`](docs/passo-04-fanout.md) |
| 5 | Correlation + health probes | [`passo-05-correlation-health.md`](docs/passo-05-correlation-health.md) |
| 6 | Postgres domínio `Compra` | [`passo-06-postgres.md`](docs/passo-06-postgres.md) |
| 7 | Transactional outbox | [`passo-07-outbox.md`](docs/passo-07-outbox.md) |
| 8–9 | OTel/Prometheus/Grafana + CI | [`passo-08-observabilidade.md`](docs/passo-08-observabilidade.md) · [`passo-09-ci.md`](docs/passo-09-ci.md) |
| 10 | Reprocess DLT + TTL | [`passo-10-dlt-reprocess-ttl.md`](docs/passo-10-dlt-reprocess-ttl.md) |
| 11 | Outbox claim `SKIP LOCKED` | [`passo-11-outbox-claim.md`](docs/passo-11-outbox-claim.md) |
| 12 | Flyway V1 + `ddl-auto: validate` | [`passo-12-flyway.md`](docs/passo-12-flyway.md) |
| 13 | HTTP Basic no admin DLQ | [`passo-13-auth-admin-dlq.md`](docs/passo-13-auth-admin-dlq.md) |
| — | Testes: JUnit 5 + Mockito · JaCoCo | [`cobertura-testes.md`](docs/cobertura-testes.md) |

## Stack

| Peça | Uso |
|------|-----|
| Java 21 / Spring Boot 4.2.0 | multi-módulo |
| `producer-api` **:8080** | HTTP + outbox (claim) + demos |
| `consumer-worker` **:8081** | PROCESSADA / FALHA + DLT + admin reprocess (Basic) |
| Kafka + Redis + Postgres | broker, idempotência, domínio/outbox (Flyway) |
| Jaeger / Prometheus / Grafana | traces OTLP · métricas · dashboard |
| GitHub Actions | CI com Testcontainers |

## Como subir

```bash
docker compose up -d
.\mvnw.cmd -pl producer-api,consumer-worker -am test
./mvnw -pl consumer-worker -am spring-boot:run
./mvnw -pl producer-api -am spring-boot:run
```

Kafka (imagem `apache/kafka`): `advertised.listeners` **nunca** usa `0.0.0.0` — apps no host falam `localhost:9092`.  
Se o broker falhou no format KRaft ou você mudou listeners/`CLUSTER_ID`:

```bash
docker compose down
docker compose up -d
# se ainda falhar (metadata antiga): docker compose down -v && docker compose up -d
```

Se o Postgres local veio de `ddl-auto: update` antigo: `docker compose down -v` e subi de novo (Flyway V1).

## Smoke

```bash
curl -si -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-1" \
  -d '{"idempotencyKey":"compra-1","produtoId":"SKU-1","quantidade":1,"clienteId":"cli-9"}'

docker exec -it kafkalab-postgres psql -U kafkalab -d kafkalab \
  -c "SELECT id, idempotency_key, topic, status, claimed_by, sent_at FROM outbox ORDER BY id DESC LIMIT 5;"

curl -s http://localhost:8080/compras/compra-1
curl -si -X POST http://localhost:8080/compras/demo/falha
# Admin DLT (sync ~2s): -si = silent+headers; -u = Basic; ?max=N = teto de msgs
curl -si -u lab:lab -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
# HTTP/1.1 200 → {"reprocessed":N,"idempotencyKeys":[...],"remainingInDlq":N}
# Legenda das flags + JSON: docs/passo-10-dlt-reprocess-ttl.md · auth: passo-13
curl -s http://localhost:8080/actuator/prometheus | findstr mensageria
```

## Fluxo principal

```text
POST /compras
  → TX: compra RECEBIDA + outbox PENDING
  → OutboxPublisher claim (SKIP LOCKED) → Kafka → SENT
  → consumer → PROCESSADA | retries → FALHA + compra.dlq
  → POST /admin/dlq/reprocess (Basic lab:lab) → Redis limpo + REPROCESSANDO + republica
```

## Links

| Serviço | URL |
|---------|-----|
| Health / Prometheus | :8080 · :8081 `/actuator/*` |
| Admin DLT | `POST :8081/admin/dlq/reprocess?max=10` (`-u lab:lab`) |
| Postgres | `localhost:5432` / `kafkalab` |
| Jaeger · Prometheus · Grafana | :16686 · :9090 · :3000 (`admin`/`admin`) |

## CI

Badge no topo → workflow [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (`Build & Testcontainers`).

- Trigger: `push` / `pull_request` em `main` · `master` · `hom` · `dev`
- JDK 21 Temurin + `./mvnw -B -pl producer-api,consumer-worker -am test`
- Testcontainers (Redis/Postgres) + `@EmbeddedKafka` no runner

Detalhes: [`docs/passo-09-ci.md`](docs/passo-09-ci.md).

## Fora de escopo (ainda consciente)

- Lag Kafka no dashboard / AdminClient
- OAuth / multi-tenant
- Senha hashed / secrets manager
