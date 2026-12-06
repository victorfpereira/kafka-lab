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
# Sem Basic → só o código (descarta body com -o NUL)
curl -s -o NUL -w "%{http_code}" -X POST "http://localhost:8081/admin/dlq/reprocess?max=1"
# 401

# Com Basic: sync (~2s de poll Kafka). Preferir -si para ver status + JSON.
curl -si -u lab:lab -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
# HTTP/1.1 200
# {"reprocessed":N,"idempotencyKeys":["..."],"remainingInDlq":N}

# Alternativa: body + código no final, sem headers
# curl -s -u lab:lab -w "\n%{http_code}\n" -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
```

## Flags do curl neste passo

| Parte | Por quê |
| --- | --- |
| `-u lab:lab` | Envia `Authorization: Basic …` (user/senha do YAML). Sem isso o Spring Security responde `401`. |
| `-X POST` | Só POST está mapeado em `/admin/dlq/reprocess`. |
| `-s` | Silencia o progress meter; combine com `-i` ou `-w`, senão a espera do poll (~2s) parece hang. |
| `-i` / `-si` | Mostra a linha de status HTTP junto com o body JSON. |
| `-w "%{http_code}"` | Útil no teste negativo (401) quando só importa o código. |
| `-o NUL` (Windows) | Descarta o body (ex.: página de erro do 401) para o `-w` ficar limpo. |
| `?max=1` / `?max=10` | Limite de mensagens; validação 1–100 no controller. |

Significado do JSON (`reprocessed`, `idempotencyKeys`, `remainingInDlq`) e da espera ~2s: [`passo-10-dlt-reprocess-ttl.md`](passo-10-dlt-reprocess-ttl.md) (“Como ler o curl e a resposta”).

## Decisões


| Decisão | Por quê |
| --- | --- |
| Stateless + CSRF off | Endpoint machine-to-machine; sem browser form. |
| In-memory user | Zero IdP. (**KISS**) |
| Só `/admin/**` | Não quebrar health/probes/CI scrape. |

Lab fechado nos extras pedidos.
