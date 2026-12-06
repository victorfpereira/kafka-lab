# Passo 8 — Observabilidade (OTel / Jaeger / Prometheus / Grafana)

Equivalente aos passos 12 (métricas) do rabbitmq-lab + tracing já iniciado no passo 5.

## O que foi feito

1. **Traces:** Micrometer → OpenTelemetry → OTLP HTTP → Jaeger (`:4318/v1/traces`, UI `:16686`)
2. **Metrics OTLP off** — Jaeger all-in-one **não** aceita `/v1/metrics` (404); scrape Prometheus em `/actuator/prometheus`
3. **Contadores de domínio** (`MensageriaCounters`):
   - `mensageria.producer.accepted` / `already_processed`
   - `mensageria.outbox.published`
   - `mensageria.consumer.processada` / `falhada`
4. **Gauges Postgres** (`MensageriaDomainMetrics`): `mensageria.compras{status}` e `mensageria.outbox{status}`
5. Compose: Jaeger + Prometheus + Grafana; dashboard provisionado `observability/grafana/dashboards/kafkalab.json`

## Decisões

| Decisão | Por quê |
| --- | --- |
| Metrics OTLP `enabled: false` | Mesmo motivo do rabbit: Jaeger local não é backend de metrics. |
| Sem lag/AdminClient Kafka | Depth de partição exigiria AdminClient + polling; gauges Postgres + contadores bastam no lab. (**YAGNI**) |
| Prefixo `mensageria.*` | Paridade didática com rabbitmq-lab (dashboard e nomes). |
| Sampling 100% | Lab local; em prod baixe `management.tracing.sampling.probability`. |
| Sem auth no Grafana | Lab (`admin`/`admin`). |

## Smoke

```bash
docker compose up -d   # inclui jaeger, prometheus, grafana
# apps...

curl -si -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-otel-1" \
  -d '{"idempotencyKey":"compra-otel-1","produtoId":"SKU-1","quantidade":1,"clienteId":"cli-9"}'

curl -s http://localhost:8080/actuator/prometheus | findstr mensageria
# UI: http://localhost:16686  ·  http://localhost:9090  ·  http://localhost:3000 (admin/admin)
```

Desligar traces: `management.tracing.export.enabled=false` (ou parar o container `jaeger`).

## Próximo

CI GitHub Actions — [`passo-09-ci.md`](passo-09-ci.md).
