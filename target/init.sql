-- Single multi-tenant target database.
-- Composite keys (tenant_id + legacy_id) make every write an idempotent upsert.

CREATE TABLE batch (
    id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id TEXT   NOT NULL,
    legacy_id BIGINT NOT NULL,
    insurer   TEXT   NOT NULL,
    number    TEXT   NOT NULL,
    status    TEXT   NOT NULL,
    UNIQUE (tenant_id, legacy_id),
    UNIQUE (tenant_id, insurer, number)
);

-- claim -> batch keeps a real FK: a claim is only written once its batch exists.
CREATE TABLE claim (
    tenant_id TEXT   NOT NULL,
    legacy_id BIGINT NOT NULL,
    batch_id  UUID   NOT NULL REFERENCES batch (id),
    patient   TEXT   NOT NULL,
    amount    NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (tenant_id, legacy_id)
);

-- High-volume child entity: FK relaxed on purpose to keep consumer lag low.
-- Orphans are possible and are fixed by the reconciler.
CREATE TABLE claim_item (
    tenant_id       TEXT   NOT NULL,
    legacy_id       BIGINT NOT NULL,
    claim_legacy_id BIGINT NOT NULL,
    description     TEXT   NOT NULL,
    amount          NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (tenant_id, legacy_id)
);
CREATE INDEX claim_item_parent ON claim_item (tenant_id, claim_legacy_id);

-- Waiting area (Aggregator with correlation key): claims whose batch has not arrived yet.
CREATE TABLE pending_claim (
    tenant_id    TEXT   NOT NULL,
    legacy_id    BIGINT NOT NULL,
    insurer      TEXT   NOT NULL,
    batch_number TEXT   NOT NULL,
    payload      JSONB  NOT NULL,
    parked_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, legacy_id)
);
CREATE INDEX pending_claim_correlation ON pending_claim (tenant_id, insurer, batch_number);
