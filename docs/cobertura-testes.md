# Cobertura de testes (kafka-lab)

## Stack

| Camada | Ferramenta |
|--------|------------|
| Unitários | **JUnit 5 + Mockito** (`@ExtendWith(MockitoExtension.class)`, `@Mock`, `@InjectMocks`) |
| Integração | Spring Boot Test + Testcontainers (Redis/Postgres) + EmbeddedKafka |
| Cobertura | **JaCoCo** (`mvn test` → `*/target/site/jacoco/index.html`) |

## O que cobrimos

- Domínio comum: persistência Compra, Redis idempotency, counters/metrics, correlation
- Producer: publicação, outbox write/claim/publisher, demos topic/fanout, Prometheus scrape, Flyway V1
- Consumer: listener compra + DLT recoverer, reprocess admin, auth Basic `/admin/**`, topic/fanout

## Gaps fora de escopo (proxies no lugar)

| Gap | Por quê | Proxy no lab |
|-----|---------|--------------|
| Jaeger UI / collector real | Exige stack OTel externa e asserts de UI | App sobe com OTel; correlation + health nos ITs |
| Grafana dashboards | UI/ops, não código Java | `PrometheusMetricsTest` + scrape `mensageria_*` |
| Dois JVMs producer+consumer juntos | Orquestração multi-processo | ITs por app com EmbeddedKafka + Testcontainers |
| Retention real da DLT (`retention.ms`) | Tempo de wall-clock | Topic DLT criado + reprocess admin IT |
| OAuth / roles finas no admin | YAGNI (lab Basic) | `AdminSecurityTest` 401/permitAll |

## JaCoCo (última medição local)

| Módulo | Instruções |
|--------|------------|
| `mensageria-comum` | **97%** |
| `producer-api` | **93%** |
| `consumer-worker` | **97%** |

```bash
./mvnw -q test
# abrir */target/site/jacoco/index.html
```
