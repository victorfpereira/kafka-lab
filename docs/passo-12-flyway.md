# Passo 12 — Flyway (schema versionado)

## O que mudou

- `spring.jpa.hibernate.ddl-auto: **validate**` (antes `update`)
- Migration `mensageria-comum/.../db/migration/V1__compra_outbox.sql`
- Starter Flyway nos apps (scripts no classpath do módulo comum)

## Por quê

`ddl-auto: update` é ótimo no lab inicial, mas:

- não versiona mudança
- pode divergir entre ambientes
- esconde breaking changes de coluna

Flyway torna o schema **revisável** no Git (mesmo em lab).

## Decisões

| Decisão | Por quê |
| --- | --- |
| V1 já com `claimed_*` | Lab ainda não tem produção antiga; um baseline limpo. (**YAGNI** baseline incremental) |
| Scripts no `mensageria-comum` | Um schema, dois apps — **DRY**. |
| `validate` pós-migrate | Hibernate confere entidades ↔ tabelas; falha cedo. |
| Sem `baseline-on-migrate` | Banco do compose é vazio; CI/Testcontainers também. |

## Lab local já com tabelas do ddl-auto

Se o Postgres do compose já tinha schema criado por Hibernate:

```bash
docker compose down -v   # apaga volume do Postgres
docker compose up -d postgres
# sobe os apps de novo → Flyway aplica V1
```

Ou: `flyway repair` / baseline manual — fora do caminho feliz do lab.

## Próximo

Auth mínima no admin DLQ.
