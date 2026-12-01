-- Logística → Despesas: acesso só para o Jefferson Logística (id 57, EMP010).
-- O Jefferson Rangel (79) fica de fora, a pedido do cliente (01/12/2026).
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT 57, 'EMP010', 'LOGISTICA', opcao, true
FROM (VALUES ('MENU_DESPESAS'), ('LANCAR_DESPESAS'), ('CONSULTAR_DESPESAS'), ('CONTAS_DESPESAS')) AS o(opcao)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = true;
