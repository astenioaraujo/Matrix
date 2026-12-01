-- =====================================================================
-- Escalas de trabalho (RH) — folga com troca periódica (5X2)
--
-- Caso real: Kauan (noturno) folga normalmente SEG,TER, mas a cada 3
-- semanas a folga de terça é substituída pela de domingo (folga DOM,SEG
-- naquela semana). Generaliza para qualquer N semanas / qualquer troca.
--
-- excecao_data_referencia: uma data que cai dentro de uma semana de
-- exceção (ex.: um domingo em que ele de fato folga). A partir dela,
-- toda semana cujo início (segunda) esteja a um múltiplo de
-- excecao_intervalo_semanas de distância da semana de referência usa
-- excecao_dias_folga no lugar de dias_folga_fixa.
-- =====================================================================

ALTER TABLE escalas_funcionarios
    ADD COLUMN excecao_dias_folga        VARCHAR,
    ADD COLUMN excecao_intervalo_semanas integer,
    ADD COLUMN excecao_data_referencia   DATE;
