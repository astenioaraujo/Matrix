-- Informar Preço de Compra para o Jefferson Logística (id 57, EMP010), 16/12/2026.
-- Ele monta os carregamentos, e o carregamento só fecha com o preço do dia do
-- pedido. Abre pelo submenu Logística → Carregamentos e por Operações → Compras
-- (MENU_COMPRAS ele já tinha). Re-executável.
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
VALUES (57, 'EMP010', 'OPERACOES', 'INFORMAR_PRECO_COMPRA', true)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = true;
