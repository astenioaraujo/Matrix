-- Transportadora do carregamento (22/12/2026). Re-executável.
-- Nula = ainda não escolhida. Marcada em lote na lista de Montar Carregamentos.
ALTER TABLE public.logistica_carregamentos
    ADD COLUMN IF NOT EXISTS id_transportadora integer
    REFERENCES public.logistica_transportadoras (id_transportadora);
