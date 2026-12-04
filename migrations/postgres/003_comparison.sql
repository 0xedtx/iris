CREATE TABLE IF NOT EXISTS gold.comparison_run (
    comparison_run_id TEXT PRIMARY KEY,
    periodo_base CHAR(7) NOT NULL,
    periodo_comparacao CHAR(7) NOT NULL,
    base_silver_run_id TEXT NOT NULL,
    comparison_silver_run_id TEXT NOT NULL,
    base_gold_run_id TEXT NOT NULL,
    comparison_gold_run_id TEXT NOT NULL,
    code_version TEXT NOT NULL,
    comparison_rules_version TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('published', 'failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (periodo_base < periodo_comparacao)
);

ALTER TABLE gold.comparison_run
    ADD COLUMN IF NOT EXISTS base_gold_run_id TEXT,
    ADD COLUMN IF NOT EXISTS comparison_gold_run_id TEXT,
    ADD COLUMN IF NOT EXISTS code_version TEXT,
    ADD COLUMN IF NOT EXISTS comparison_rules_version TEXT;

CREATE TABLE IF NOT EXISTS gold.fato_variacao_estabelecimentos (
    periodo_base CHAR(7) NOT NULL,
    periodo_comparacao CHAR(7) NOT NULL,
    categoria_diferenca TEXT NOT NULL,
    uf_base TEXT NOT NULL,
    uf_comparacao TEXT NOT NULL,
    municipio_rfb_base TEXT NOT NULL,
    municipio_rfb_comparacao TEXT NOT NULL,
    cnae_base TEXT NOT NULL,
    cnae_comparacao TEXT NOT NULL,
    natureza_base TEXT NOT NULL,
    natureza_comparacao TEXT NOT NULL,
    quantidade_chaves BIGINT NOT NULL CHECK (quantidade_chaves >= 0),
    ativos_base BIGINT NOT NULL CHECK (ativos_base >= 0),
    ativos_comparacao BIGINT NOT NULL CHECK (ativos_comparacao >= 0),
    variacao_absoluta BIGINT NOT NULL,
    variacao_percentual DOUBLE PRECISION,
    comparison_run_id TEXT NOT NULL REFERENCES gold.comparison_run(comparison_run_id),
    comparison_rules_version TEXT NOT NULL,
    PRIMARY KEY (comparison_run_id, categoria_diferenca, uf_base, uf_comparacao,
        municipio_rfb_base, municipio_rfb_comparacao, cnae_base, cnae_comparacao,
        natureza_base, natureza_comparacao)
);

CREATE TABLE IF NOT EXISTS gold.comparison_publication (
    dataset TEXT PRIMARY KEY,
    periodo_base CHAR(7) NOT NULL,
    periodo_comparacao CHAR(7) NOT NULL,
    comparison_run_id TEXT NOT NULL REFERENCES gold.comparison_run(comparison_run_id),
    published_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS comparison_lookup_idx
    ON gold.fato_variacao_estabelecimentos
    (comparison_run_id, uf_base, uf_comparacao, categoria_diferenca);
