# Passo 13 — Auth de lab no admin DLQ

## O que foi feito

- Spring Security **só no consumer-worker**
- `POST /admin/**` exige **HTTP Basic**
- Credenciais em YAML: `compra.admin.username` / `compra.admin.password` (default `lab`/`lab`)
- Health, prometheus e demais rotas: **permitAll**
- Grafana continua `admin`/`admin` (compose)

## Por quê Basic e não OAuth

| Opção | Veredito |
| --- | --- |
| OAuth / OIDC / multi-tenant | Overkill para lab local (**YAGNI**) |
| API key header | Também válido; Basic já tem tooling (`curl -u`) |
| Proteger o producer inteiro | Não há superfície admin lá |

Senha `{noop}` no `UserDetailsService` — lab only; nunca produção.

## Smoke

```bash
curl -s -o NUL -w "%{http_code}" -X POST "http://localhost:8081/admin/dlq/reprocess?max=1"
# 401

# Com Basic: resposta sync (~2s) — use -i (headers+body) ou -w para o status
curl -si -u lab:lab -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
# HTTP/1.1 200
# {"reprocessed":N,"idempotencyKeys":["..."],"remainingInDlq":N}

# Alternativa sem headers HTTP:
# curl -s -u lab:lab -w "\n%{http_code}\n" -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
```

## Decisões

| Decisão | Por quê |
| --- | --- |
| Stateless + CSRF off | Endpoint machine-to-machine; sem browser form. |
| In-memory user | Zero IdP. (**KISS**) |
| Só `/admin/**` | Não quebrar health/probes/CI scrape. |

Lab fechado nos extras pedidos.
