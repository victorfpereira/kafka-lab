# Passo 9 — CI GitHub Actions

Equivalente ao passo 13 do rabbitmq-lab.

## O que foi feito

Workflow [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) — badge no topo do [`README.md`](../README.md):

```md
[![CI](https://github.com/victorfpereira/kafka-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/victorfpereira/kafka-lab/actions/workflows/ci.yml)
```

- trigger: `push`/`pull_request` em `main` / `master` / `hom` / `dev`
- JDK 21 Temurin + cache Maven
- `./mvnw -B -pl producer-api,consumer-worker -am test`
- Testcontainers no runner (Redis + Postgres); Kafka via `@EmbeddedKafka`

## Decisões

| Decisão | Por quê |
| --- | --- |
| Só `test` (sem `package`/`deploy`) | Lab; prova build + ITs. |
| Sem services: no workflow | Containers sobem via Testcontainers (Docker do `ubuntu-latest`). |
| `concurrency` cancel-in-progress | Evita fila de Actions no mesmo ref. |

## Como verificar

Após o push em `main`, abra **Actions → CI → Build & Testcontainers**.

## Fora de escopo (consciente)

- Reprocess admin de DLT / TTL de mensagens mortas
- Multi-publisher outbox com claim/lock
- Flyway, auth, lag Kafka no dashboard
