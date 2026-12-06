# Passo 5 — Correlation id + health

Equivalente didático aos passos 6–7 do rabbitmq-lab: o **split** producer/consumer já existia no scaffold; aqui endurecemos **propagação de correlation** e **actuator/health**.

## O que foi feito

1. **`CorrelationSupport` + `TraceCorrelation`** em `mensageria-comum`
   - Resolve: header `X-Correlation-Id` → `traceId` ativo (OTel) → UUID
   - MDC `correlationId` (logs `[corr=...]`)
   - Baggage Micrometer quando há `Tracer`
   - Header Kafka `X-Correlation-Id` no `ProducerRecord`

2. **Controllers** usam `traceCorrelation.call(...)` e devolvem o mesmo header na resposta.

3. **Producers** (fluxo + demos topic/fanout) gravam correlation no **payload** (`CompraEvent`) **e** no **header Kafka**.

4. **Consumers** leem header → fallback payload → MDC durante o processamento.

5. **Health**
   - `/actuator/health` com detalhes
   - Probes: `/actuator/health/liveness` e `/readiness` (`management.endpoint.health.probes.enabled=true`)
   - Redis ligado; DB/JPA ainda desligado (sem domínio)

## Decisões

| Decisão | Por quê |
| --- | --- |
| Header Kafka **+** campo no JSON | Header é o canal “de transporte”; payload ajuda debug e sobrevive a ferramentas que descartam headers. (**DRY** leve, não só um ou outro.) |
| `TraceCorrelation` no comum | Mesma regra nos dois apps (**DRY**); scan `br.com.eurekacode.kafkalab` já pega o `@Component`. |
| Probes habilitados agora | Split já é multi-processo; liveness/readiness são o mínimo operacional sem inventar k8s. (**YAGNI** de mais infra.) |
| Sem Postgres neste passo | Ordem do lab: correlation/health → domínio depois. |

## Kafka headers ≠ AMQP correlationId

No Rabbit, `MessageProperties.correlationId` + header custom. No Kafka não há campo nativo equivalente: usamos **header de registro** com o mesmo nome HTTP (`X-Correlation-Id`) para manter o contrato mental do lab.

## Smoke

```bash
curl -si -X POST http://localhost:8080/compras/demo/ok \
  -H "X-Correlation-Id: demo-corr-1"
# resposta traz X-Correlation-Id: demo-corr-1
# log consumer: [corr=demo-corr-1 ...]

curl -s http://localhost:8080/actuator/health
curl -s http://localhost:8081/actuator/health/readiness
```

## Próximo

**Postgres de domínio** (`Compra` + status); Redis continua só idempotência.
