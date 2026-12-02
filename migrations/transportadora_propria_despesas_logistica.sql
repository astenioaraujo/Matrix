-- Logística → Despesas: terceira opção de "onde foi feita" (02/12/2026) —
-- Transportadora própria. Exatamente uma das três: posto (cod_filial),
-- fornecedor externo ou transportadora própria.
ALTER TABLE public.logistica_despesas
    ADD COLUMN IF NOT EXISTS transportadora_propria boolean NOT NULL DEFAULT false;

ALTER TABLE public.logistica_despesas DROP CONSTRAINT IF EXISTS ck_logistica_despesas_local;
ALTER TABLE public.logistica_despesas ADD CONSTRAINT ck_logistica_despesas_local
    CHECK ((cod_filial IS NOT NULL)::int + fornecedor_externo::int + transportadora_propria::int <= 1);
