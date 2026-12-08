-- Fardamentos — acesso completo para a Suênia (EMP010), 01/12/2026.
-- 08/12/2026: + CONFIGURAR_FARDAMENTOS (bloqueio de pedidos, tipos, acessos).
-- Pedido do cliente: todas as opções de Fardamentos. Ela já enxerga os 27
-- postos em usuarios_filiais. Os chefes de pista medicoesNN já tinham
-- Solicitar + Consultar desde criar_fardamentos_rh.sql. Re-executável.
INSERT INTO public.usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT u.id_usuario, 'EMP010', 'RH', p.opcao, TRUE
  FROM public.usuarios u
  JOIN public.usuarios_empresas ue
    ON ue.id_usuario = u.id_usuario AND ue.cod_empresa = 'EMP010'
 CROSS JOIN (VALUES ('MENU'), ('MENU_FARDAMENTOS'), ('SOLICITAR_FARDAMENTOS'),
                    ('CONSULTAR_FARDAMENTOS'), ('ENVIAR_FARDAMENTOS'),
                    ('COMPRA_FARDAMENTOS'), ('CONFIGURAR_FARDAMENTOS')) AS p(opcao)
 WHERE u.ativo
   AND u.email = 'redelucenabsf2022@gmail.com'
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao)
DO UPDATE SET ativo = TRUE;
