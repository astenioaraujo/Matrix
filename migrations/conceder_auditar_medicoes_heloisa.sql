-- Auditar Medições para a Heloísa (32), EMP010 (29/12/2026). Re-executável.
INSERT INTO public.usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
VALUES (32, 'EMP010', 'OPERACOES', 'AUDITAR_MEDICOES', TRUE)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao)
DO UPDATE SET ativo = TRUE;
