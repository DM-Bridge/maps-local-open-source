CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS reference_entry (
    reference_id text PRIMARY KEY,
    reference_type text NOT NULL CHECK (reference_type IN ('standard_term', 'standard_word')),
    customer_id uuid,
    label text NOT NULL,
    aliases text[] NOT NULL,
    definition text,
    catalog_version text NOT NULL,
    reference_version text NOT NULL,
    domain_reference_id text,
    domain_name text,
    physical_name text,
    data_type text,
    normalized_names text[] NOT NULL,
    searchable text NOT NULL,
    embedding vector NOT NULL
);

CREATE INDEX IF NOT EXISTS reference_scope ON reference_entry (customer_id, reference_type);
CREATE INDEX IF NOT EXISTS reference_names ON reference_entry USING gin (normalized_names);
CREATE INDEX IF NOT EXISTS reference_trigrams ON reference_entry USING gin (searchable gin_trgm_ops);

CREATE TABLE IF NOT EXISTS index_version (
    name text PRIMARY KEY,
    fingerprint text NOT NULL
);
