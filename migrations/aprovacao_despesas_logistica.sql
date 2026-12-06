-- Logística → Despesas: aprovação de despesas (06/12/2026).
--
-- Quem aprova é quem tem a permissão LOGISTICA/APROVAR_DESPESAS — a tela
-- "Aprovadores" (Despesas → Aprovadores) só liga e desliga essa permissão
-- por usuário da empresa. Uma tabela de aprovadores à parte seria a mesma
-- verdade em dois lugares.
--
-- A tela de aprovadores fica atrás de APROVADORES_DESPESAS, não concedida a
-- ninguém (só superusuário): quem lança não escolhe quem aprova.

ALTER TABLE public.logistica_despesas
    ADD COLUMN IF NOT EXISTS aprovada            boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS aprovada_em         timestamp without time zone,
    ADD COLUMN IF NOT EXISTS id_usuario_aprovou  integer,
    ADD COLUMN IF NOT EXISTS nome_aprovou        character varying;

INSERT INTO permissoes_catalogo (sistema, opcao, descricao, ordem, ativo) VALUES
    ('LOGISTICA', 'APROVAR_DESPESAS',     'Aprovar Despesas',               2008, true),
    ('LOGISTICA', 'APROVADORES_DESPESAS', 'Aprovadores de Despesas (config.)', 2009, true)
ON CONFLICT DO NOTHING;

-- Thaís (51, EMP010) aprova. Ela já tem MENU + MENU_DESPESAS + CONSULTAR_DESPESAS.
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
VALUES (51, 'EMP010', 'LOGISTICA', 'APROVAR_DESPESAS', true)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = true;
