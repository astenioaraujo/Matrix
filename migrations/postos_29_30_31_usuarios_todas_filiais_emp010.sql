-- Lucena (EMP010), 29/12/2026: Olinda II (29), Vista Serrana (30) e Jericó (31)
-- para quem já acessa todos os outros postos ativos. Gerentes de um ou dois
-- postos ficam de fora. Re-executável.
INSERT INTO public.usuarios_filiais (id_usuario, cod_empresa, cod_filial, ativo)
SELECT u.id_usuario, 'EMP010', n.cod_filial, TRUE
  FROM public.usuarios u
  JOIN public.usuarios_empresas e
    ON e.id_usuario = u.id_usuario AND e.cod_empresa = 'EMP010' AND e.ativo
 CROSS JOIN (VALUES (29), (30), (31)) AS n(cod_filial)
 WHERE u.ativo
   AND EXISTS (SELECT 1 FROM public.usuarios_filiais x
                WHERE x.id_usuario = u.id_usuario AND x.cod_empresa = 'EMP010' AND x.ativo)
   AND NOT EXISTS (
       SELECT 1 FROM public.filiais f
        WHERE f.cod_empresa = 'EMP010' AND f.ativo AND f.cod_filial NOT IN (29, 30, 31)
          AND NOT EXISTS (SELECT 1 FROM public.usuarios_filiais x
                           WHERE x.id_usuario = u.id_usuario AND x.cod_empresa = 'EMP010'
                             AND x.cod_filial = f.cod_filial AND x.ativo))
ON CONFLICT (id_usuario, cod_empresa, cod_filial) DO UPDATE SET ativo = TRUE;
