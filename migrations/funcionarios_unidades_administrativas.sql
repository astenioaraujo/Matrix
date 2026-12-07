-- =====================================================================
-- Funcionários nas unidades administrativas (06/12/2026)
--
-- O funcionário do RH passa a poder estar num posto (cod_filial) OU numa
-- unidade administrativa (Administrativo, Motoristas — ver
-- criar_unidades_administrativas.sql). Nunca nos dois. Os dois em branco
-- continuam valendo para os cadastros antigos ainda sem lotação.
--
-- Movimentações: origem e destino da transferência também podem ser
-- unidade administrativa.
-- =====================================================================

ALTER TABLE public.funcionarios
    ADD COLUMN IF NOT EXISTS id_unidade_administrativa integer
        REFERENCES public.unidades_administrativas (id_unidade_administrativa);

ALTER TABLE public.funcionarios DROP CONSTRAINT IF EXISTS ck_funcionarios_lotacao;
ALTER TABLE public.funcionarios
    ADD CONSTRAINT ck_funcionarios_lotacao
    CHECK (num_nonnulls(cod_filial, id_unidade_administrativa) <= 1);

ALTER TABLE public.funcionarios_movimentacoes
    ADD COLUMN IF NOT EXISTS id_unidade_origem integer
        REFERENCES public.unidades_administrativas (id_unidade_administrativa),
    ADD COLUMN IF NOT EXISTS id_unidade_destino integer
        REFERENCES public.unidades_administrativas (id_unidade_administrativa);

ALTER TABLE public.funcionarios_movimentacoes DROP CONSTRAINT IF EXISTS ck_funcionarios_mov_origem;
ALTER TABLE public.funcionarios_movimentacoes
    ADD CONSTRAINT ck_funcionarios_mov_origem
    CHECK (num_nonnulls(cod_filial_origem, id_unidade_origem) <= 1);

ALTER TABLE public.funcionarios_movimentacoes DROP CONSTRAINT IF EXISTS ck_funcionarios_mov_destino;
ALTER TABLE public.funcionarios_movimentacoes
    ADD CONSTRAINT ck_funcionarios_mov_destino
    CHECK (num_nonnulls(cod_filial_destino, id_unidade_destino) <= 1);
