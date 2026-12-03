CREATE TABLE batch (
    id      BIGSERIAL PRIMARY KEY,
    insurer TEXT NOT NULL,
    number  TEXT NOT NULL,
    status  TEXT NOT NULL DEFAULT 'OPEN',
    UNIQUE (insurer, number)
);

-- A claim points to its batch by natural key only (no FK, as in many legacy systems).
CREATE TABLE claim (
    id           BIGSERIAL PRIMARY KEY,
    insurer      TEXT NOT NULL,
    batch_number TEXT NOT NULL,
    patient      TEXT NOT NULL,
    amount       NUMERIC(12, 2) NOT NULL
);

CREATE TABLE claim_item (
    id          BIGSERIAL PRIMARY KEY,
    claim_id    BIGINT NOT NULL,
    description TEXT NOT NULL,
    amount      NUMERIC(12, 2) NOT NULL
);

-- Debezium signaling table: inserting a row here triggers an incremental snapshot.
CREATE TABLE debezium_signal (
    id   VARCHAR(42) PRIMARY KEY,
    type VARCHAR(32) NOT NULL,
    data VARCHAR(2048)
);
