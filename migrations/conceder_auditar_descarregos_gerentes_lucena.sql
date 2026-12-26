-- Auditar Descarregos para os gerentes medicoesNN da EMP010 (26/12/2026).
-- Cada um vê só as filiais ligadas a ele em usuarios_filiais; a permissão não
-- muda isso. Re-executável: rodar de novo depois de criar um medicoesNN novo.
INSERT INTO public.usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT u.id_usuario, 'EMP010', 'OPERACOES', 'AUDITAR_DESCARREGOS', TRUE
  FROM public.usuarios u
  JOIN public.usuarios_empresas e
    ON e.id_usuario = u.id_usuario AND e.cod_empresa = 'EMP010' AND e.ativo
 WHERE u.ativo
   AND u.email ~* '^medicoes[0-9]+@lucena[.]com[.]br$'
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao)
DO UPDATE SET ativo = TRUE;
