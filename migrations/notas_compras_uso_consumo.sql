-- Uso e Consumo: foto (ou PDF) da notinha em cada compra (22/12/2026).
-- `nota_em` (UTC) é quando a nota foi anexada: o arquivo é apagado 6 meses depois;
-- a compra fica, e `nome_nota` continua dizendo que ela teve nota.
ALTER TABLE suprimentos_compras
    ADD COLUMN IF NOT EXISTS arquivo_nota character varying,
    ADD COLUMN IF NOT EXISTS nome_nota character varying,
    ADD COLUMN IF NOT EXISTS nota_em timestamp without time zone;

CREATE INDEX IF NOT EXISTS idx_suprimentos_compras_nota_em
    ON suprimentos_compras (cod_empresa, nota_em) WHERE arquivo_nota IS NOT NULL;
