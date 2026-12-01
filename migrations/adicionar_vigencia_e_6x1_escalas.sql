-- =====================================================================
-- Escalas de trabalho (RH) — vigência por linha e escala 6x1
--
-- Caso real: Kauan (Fernando Pedroza, noturno) troca de 6x1 (folga só
-- domingo) para 5x2 (folga seg+ter) no meio do mês, em 16/12/2026. Mesma
-- pessoa, duas regras diferentes em períodos diferentes do mesmo mês —
-- por isso vigência por linha, não um campo só na escala toda. Repete o
-- nome em duas linhas (como já se faz para turno de semana x fim de
-- semana), cada uma valendo só no seu intervalo de datas.
-- =====================================================================

ALTER TABLE escalas_funcionarios
    ADD COLUMN vigencia_inicio DATE,
    ADD COLUMN vigencia_fim    DATE;

ALTER TABLE escalas_funcionarios DROP CONSTRAINT escalas_funcionarios_tipo_escala_check;
ALTER TABLE escalas_funcionarios
    ADD CONSTRAINT escalas_funcionarios_tipo_escala_check
    CHECK (tipo_escala IN ('5X2', '6X1', '12X36'));
