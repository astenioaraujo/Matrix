-- Suprimentos → Lubrificantes, com todas as opções, para a Heloísa (id 32),
-- EMP010 — 22/12/2026, a pedido do cliente. Re-executável.
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
VALUES (32, 'EMP010', 'SUPRIMENTOS', 'LUBRIFICANTES', TRUE),
       (32, 'EMP010', 'SUPRIMENTOS', 'COMPRAS_LUBRIFICANTES', TRUE),
       (32, 'EMP010', 'SUPRIMENTOS', 'RECEBIMENTOS_LUBRIFICANTES', TRUE),
       (32, 'EMP010', 'SUPRIMENTOS', 'RELATORIO_ANUAL_LUBRIFICANTES', TRUE)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = TRUE;
