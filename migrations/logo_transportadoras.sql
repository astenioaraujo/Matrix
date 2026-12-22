-- Logo da transportadora (22/12/2026). Re-executável.
-- Caminho no bucket "logistica-logos" (imagem sempre reduzida antes de subir).
ALTER TABLE public.logistica_transportadoras
    ADD COLUMN IF NOT EXISTS logo character varying;
