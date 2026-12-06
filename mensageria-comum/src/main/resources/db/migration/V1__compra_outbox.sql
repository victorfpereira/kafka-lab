-- Schema inicial: domínio compra + outbox (inclui claim columns do passo 11).

CREATE TABLE compra (
    id              BIGSERIAL PRIMARY KEY,
    idempotency_key VARCHAR(120) NOT NULL,
    produto_id      VARCHAR(80)  NOT NULL,
    quantidade      INTEGER      NOT NULL,
    cliente_id      VARCHAR(80)  NOT NULL,
    status          VARCHAR(20)  NOT NULL,
    correlation_id  VARCHAR(80),
    created_at      TIMESTAMPTZ  NOT NULL,
    updated_at      TIMESTAMPTZ  NOT NULL,
    CONSTRAINT uk_compra_idempotency_key UNIQUE (idempotency_key)
);

CREATE TABLE outbox (
    id              BIGSERIAL PRIMARY KEY,
    idempotency_key VARCHAR(120) NOT NULL,
    topic           VARCHAR(120) NOT NULL,
    payload         TEXT         NOT NULL,
    correlation_id  VARCHAR(80),
    status          VARCHAR(20)  NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL,
    sent_at         TIMESTAMPTZ,
    claimed_at      TIMESTAMPTZ,
    claimed_by      VARCHAR(120),
    CONSTRAINT uk_outbox_idempotency_key UNIQUE (idempotency_key)
);
