-- Logística → Despesas: só consulta para a Thaís (id 51, EMP010), 01/12/2026.
-- MENU abre o módulo Logística, MENU_DESPESAS o submenu, CONSULTAR_DESPESAS a tela.
-- Não recebe Lançar nem Contas de Despesa.
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT 51, 'EMP010', 'LOGISTICA', opcao, true
FROM (VALUES ('MENU'), ('MENU_DESPESAS'), ('CONSULTAR_DESPESAS')) AS o(opcao)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = true;
