-- MUB (EMP015): lojas de venda ao público.
-- Decisão do cliente (08/12/2026): as lojas são numeradas a partir da filial 11
-- (loja 1 = filial 11, loja 2 = filial 12, ...). As filiais 1 a 10 ficam para a
-- indústria (1 = Fábrica, 2 = Utitextil).
-- 12 = CNPJ 30.285.887/0003-34 (Loja Petrópolis no banco).
-- 13 = Outlet Ponta Negra, CNPJ próprio (Terras Potiguares, 47.936.512/0001-28),
--      tratado como filial, do mesmo jeito que a Utitextil (09/12/2026).
-- Re-executável: não duplica nem altera filial já existente.
BEGIN;

INSERT INTO public.filiais (cod_empresa, cod_filial, nome_filial, nome_filial_importacao, ativo)
SELECT 'EMP015', v.cod_filial, v.nome, v.nome_imp, true
  FROM (VALUES (11, 'Loja São José', 'LOJA SAO JOSE'),
               (12, 'Loja CCAB Sul', 'LOJA CCAB SUL'),
               (13, 'Outlet Ponta Negra', 'OUTLET PONTA NEGRA')) AS v(cod_filial, nome, nome_imp)
 WHERE NOT EXISTS (SELECT 1 FROM public.filiais f
                    WHERE f.cod_empresa = 'EMP015' AND f.cod_filial = v.cod_filial);

COMMIT;
