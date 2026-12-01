-- Logística → Despesas: quem pagou a despesa (01/12/2026) — 'MOTORISTA' ou
-- 'EMPRESA'. Texto livre no banco (convenção do projeto); a lista válida mora
-- em PAGA_POR_DESPESA (routes/logistica_routes.py). Nula só em lançamento
-- anterior ao campo (não havia nenhum).
ALTER TABLE public.logistica_despesas ADD COLUMN IF NOT EXISTS paga_por character varying;
