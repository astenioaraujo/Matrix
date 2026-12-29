-- Lucena (EMP010): Olinda II (29), Vista Serrana (30) e Jericó (31) entram na
-- Area III - Ayanne (id 7), depois dos postos que já estavam nela. Idempotente.
-- Um posto só pode estar em uma área; se já estiver em alguma, fica como está.

BEGIN;

INSERT INTO public.areas_filiais (cod_empresa, id_area, cod_filial, ordem)
SELECT a.cod_empresa, a.id_area, v.cod_filial, v.ordem
  FROM public.areas a
 CROSS JOIN (VALUES (29, 60), (30, 70), (31, 80)) AS v(cod_filial, ordem)
 WHERE a.cod_empresa = 'EMP010' AND a.id_area = 7 AND a.nome_area = 'Area III - Ayanne'
ON CONFLICT (cod_empresa, cod_filial) DO NOTHING;

COMMIT;
