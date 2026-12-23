-- Compras em Logística (Acompanhar Carregamentos, só consulta): concedida só à
-- Heloísa (id 32) na EMP010, a pedido do cliente (23/12/2026). Re-executável.
INSERT INTO public.usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo) VALUES
    (32, 'EMP010', 'OPERACOES', 'COMPRAS_ACOMPANHAR_CARREGAMENTOS', TRUE)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = TRUE;
