-- Observação livre na aferição (Operações → Aferições → Informar): nota sobre
-- a bomba/bico quando algo saiu do normal (ex.: chamou o mecânico, resolveu
-- sozinho, precisou repetir a leitura digitada/de baixa). Opcional, não
-- confundir com a justificativa de ciclo não realizado, que fica em
-- afericoes_justificativas (migrations/criar_afericoes_justificativas.sql).

ALTER TABLE public.afericoes ADD COLUMN IF NOT EXISTS observacao text;
