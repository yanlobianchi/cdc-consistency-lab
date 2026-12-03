-- Two legacy single-tenant databases, one per hospital (tenant).
-- Same schema in both; no foreign key between claim and batch: in the legacy
-- system a batch is identified by its natural key (insurer + number).

CREATE DATABASE legacy_a;
CREATE DATABASE legacy_b;

\connect legacy_a
\i /docker-entrypoint-initdb.d/schema.sql.inc

\connect legacy_b
\i /docker-entrypoint-initdb.d/schema.sql.inc
