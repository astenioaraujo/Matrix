-- CNPJ das filiais da EMP010 (Lucena) que ainda estavam sem, para a Logística
-- (composição e resumo do carregamento). Origem: planilha de CNPJ × código
-- Petrobahia enviada pelo cliente em 16/12/2026. Todos conferidos no dígito
-- verificador; os 19 já cadastrados batem com a planilha.
-- "João Pessoa - Jaguaribe" (47.295.980/0001-60) não tem filial cadastrada.
-- Re-executável: só preenche filial ainda sem CNPJ.

UPDATE public.filiais f
   SET cnpj = v.cnpj
  FROM (VALUES
        (2,  '05.375.834/0001-03'),  -- Bonito II
        (6,  '15.369.972/0001-25'),  -- Conceição II
        (7,  '17.220.038/0001-72'),  -- Coremas I
        (8,  '27.170.113/0001-91'),  -- Coremas II
        (20, '05.988.476/0002-87'),  -- Santana
        (25, '09.092.045/0001-08'),  -- Ribeira
        (26, '53.803.993/0001-04'),  -- Paratibe
        (27, '26.917.738/0001-01')   -- Boqueirão
       ) AS v(cod_filial, cnpj)
 WHERE f.cod_empresa = 'EMP010'
   AND f.cod_filial = v.cod_filial
   AND coalesce(f.cnpj, '') = '';
