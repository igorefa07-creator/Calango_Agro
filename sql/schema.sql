-- Base de auditoria. Os registros são acrescentados a cada execução, nunca sobrescritos.

CREATE TABLE IF NOT EXISTS coleta (
    coleta_id         UUID PRIMARY KEY,
    flow_run_id       TEXT NOT NULL,
    data_ref          DATE NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('SUCESSO', 'FALHA')),
    total_municipios  INTEGER NOT NULL,
    total_falhas      INTEGER NOT NULL,
    total_suspeitos   INTEGER NOT NULL,
    simulado          BOOLEAN NOT NULL DEFAULT FALSE,
    regras            JSONB NOT NULL,
    criado_em         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS coleta_municipio (
    coleta_id             UUID NOT NULL REFERENCES coleta (coleta_id),
    data_ref              DATE NOT NULL,
    municipio             TEXT NOT NULL,
    latitude              NUMERIC(9, 6) NOT NULL,
    longitude             NUMERIC(9, 6) NOT NULL,
    status                TEXT NOT NULL CHECK (status IN ('OK', 'SUSPEITO', 'FALHA')),
    simulado              BOOLEAN NOT NULL DEFAULT FALSE,
    chuva_30d_mm          NUMERIC(8, 2),
    chuva_prevista_7d_mm  NUMERIC(8, 2),
    temp_open_meteo_c     NUMERIC(5, 2),
    temp_openweather_c    NUMERIC(5, 2),
    diferenca_temp_c      NUMERIC(5, 2),
    erro                  TEXT,
    resposta_open_meteo   JSONB,   -- resposta original das fontes: a "prova" do dia
    resposta_openweather  JSONB,
    PRIMARY KEY (coleta_id, municipio)
);

CREATE TABLE IF NOT EXISTS decisao_apolice (
    indenizacao_run_id    TEXT NOT NULL,
    apolice_id            TEXT NOT NULL,
    coleta_id             UUID NOT NULL REFERENCES coleta (coleta_id),
    data_ref              DATE NOT NULL,
    municipio             TEXT NOT NULL,
    cultura               TEXT,
    limite_mm             NUMERIC(8, 2) NOT NULL,
    valor_segurado        NUMERIC(14, 2) NOT NULL,
    fator                 NUMERIC(6, 4) NOT NULL,
    chuva_30d_mm          NUMERIC(8, 2),
    chuva_prevista_7d_mm  NUMERIC(8, 2),
    decisao               TEXT NOT NULL CHECK (decisao IN ('INDENIZAR', 'ALERTA', 'CONFERENCIA_MANUAL', 'SEM_ACAO')),
    valor_indenizacao     NUMERIC(14, 2) NOT NULL,
    motivo                TEXT NOT NULL,
    simulado              BOOLEAN NOT NULL DEFAULT FALSE,
    calculado_em          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (indenizacao_run_id, apolice_id)
);

CREATE INDEX IF NOT EXISTS idx_coleta_data ON coleta (data_ref, criado_em DESC);
CREATE INDEX IF NOT EXISTS idx_decisao_data ON decisao_apolice (data_ref, calculado_em DESC);

-- Lista oficial de cada dia: a execução mais recente, ignorando demonstrações simuladas.
CREATE OR REPLACE VIEW decisao_vigente AS
SELECT d.*
  FROM decisao_apolice d
  JOIN (SELECT DISTINCT ON (data_ref) data_ref, indenizacao_run_id
          FROM decisao_apolice
         WHERE NOT simulado
         ORDER BY data_ref, calculado_em DESC) ultima
    ON ultima.data_ref = d.data_ref AND ultima.indenizacao_run_id = d.indenizacao_run_id;
