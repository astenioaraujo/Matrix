-- Logística → Despesas: onde a despesa foi feita (01/12/2026).
-- Ou num posto da rede (cod_filial), ou num fornecedor externo — nunca os dois.
-- Filial por (cod_empresa, cod_filial), convenção do projeto.
ALTER TABLE public.logistica_despesas ADD COLUMN IF NOT EXISTS cod_filial integer;
ALTER TABLE public.logistica_despesas
    ADD COLUMN IF NOT EXISTS fornecedor_externo boolean NOT NULL DEFAULT false;

ALTER TABLE public.logistica_despesas DROP CONSTRAINT IF EXISTS ck_logistica_despesas_local;
ALTER TABLE public.logistica_despesas ADD CONSTRAINT ck_logistica_despesas_local
    CHECK (NOT (fornecedor_externo AND cod_filial IS NOT NULL));
