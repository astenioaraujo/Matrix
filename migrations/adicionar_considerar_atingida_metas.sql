-- Acompanhamento de Metas: posto que ficou logo abaixo da meta pode ser
-- considerado com 100% (decisão de quem cuida da premiação, posto a posto e mês
-- a mês). A marca fica na própria meta; venda, % , prêmio e pontos continuam
-- calculados na consulta.
ALTER TABLE public.vendas_metas
    ADD COLUMN IF NOT EXISTS considerar_atingida boolean NOT NULL DEFAULT false;
