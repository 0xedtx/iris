CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.dataset_publication (
    dataset TEXT NOT NULL,
    publication CHAR(7) NOT NULL,
    gold_run_id TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    source TEXT NOT NULL,
    universe TEXT NOT NULL,
    PRIMARY KEY (dataset, publication)
);

CREATE TABLE IF NOT EXISTS gold.fato_estabelecimentos_ativos (
    publication CHAR(7) NOT NULL,
    uf CHAR(2) NOT NULL,
    municipio_rfb TEXT NOT NULL,
    codigo_ibge7 CHAR(7),
    status_mapeamento_municipio TEXT NOT NULL,
    cnae_principal TEXT NOT NULL,
    cnae_divisao TEXT,
    cnae_secao TEXT,
    natureza_juridica TEXT NOT NULL,
    quantidade_estabelecimentos BIGINT NOT NULL CHECK (quantidade_estabelecimentos > 0),
    dimensao_cnae_versao TEXT NOT NULL,
    mapeamento_municipio_versao TEXT,
    silver_run_id TEXT NOT NULL,
    gold_run_id TEXT NOT NULL,
    PRIMARY KEY (gold_run_id, publication, uf, municipio_rfb, cnae_principal, natureza_juridica)
);

CREATE TABLE IF NOT EXISTS gold.run_metadata (
    gold_run_id TEXT PRIMARY KEY,
    publication CHAR(7) NOT NULL,
    silver_run_id TEXT NOT NULL,
    code_version TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    row_count BIGINT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    status TEXT NOT NULL,
    source TEXT NOT NULL,
    universe TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS fato_ativos_lookup_idx
    ON gold.fato_estabelecimentos_ativos (gold_run_id, uf, municipio_rfb, cnae_principal, natureza_juridica);
