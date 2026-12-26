-- Auditar Descarregos para Heloísa (32), Jefferson Logística (57) e Jefferson
-- Rangel (79), EMP010, em todas as filiais (26/12/2026). Re-executável.
INSERT INTO public.usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT v.id, 'EMP010', 'OPERACOES', 'AUDITAR_DESCARREGOS', TRUE
  FROM (VALUES (32), (57), (79)) AS v(id)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao)
DO UPDATE SET ativo = TRUE;

-- Todas as filiais ativas: só faltava Boqueirão (27) para o Jefferson Logística.
UPDATE public.usuarios_filiais x SET ativo = TRUE
  FROM public.filiais f
 WHERE f.cod_empresa = 'EMP010' AND f.ativo
   AND x.cod_empresa = f.cod_empresa AND x.cod_filial = f.cod_filial
   AND x.id_usuario IN (32, 57, 79) AND NOT x.ativo;

INSERT INTO public.usuarios_filiais (id_usuario, cod_empresa, cod_filial, ativo)
SELECT v.id, f.cod_empresa, f.cod_filial, TRUE
  FROM (VALUES (32), (57), (79)) AS v(id)
  JOIN public.filiais f ON f.cod_empresa = 'EMP010' AND f.ativo
 WHERE NOT EXISTS (
     SELECT 1 FROM public.usuarios_filiais x
      WHERE x.id_usuario = v.id AND x.cod_empresa = f.cod_empresa AND x.cod_filial = f.cod_filial);
