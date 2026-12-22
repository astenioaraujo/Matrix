-- Filial que é indústria (22/12/2026): o Resultado da Indústria soma só elas.
-- Marcada em Configurações → Filiais (coluna só aparece em empresa de moda).
-- Na MUB: Fábrica (1) e Utitextil (2).
ALTER TABLE filiais ADD COLUMN IF NOT EXISTS industria boolean NOT NULL DEFAULT false;
UPDATE filiais SET industria = true WHERE cod_empresa = 'EMP015' AND cod_filial IN (1, 2);
