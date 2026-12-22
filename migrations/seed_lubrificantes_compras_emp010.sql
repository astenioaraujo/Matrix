-- Compras de lubrificantes da planilha COMPRAS_LUBRIFICANTE.xlsx (EMP010), carga de
-- 22/12/2026: 30 linhas, R$ 54.543,67. Rodar de novo não duplica (nome_usuario
-- 'Planilha'). Grafias juntadas: maiúsculas e LUBRAZ = LUBRAX.
INSERT INTO suprimentos_lubrificantes_cadastros (cod_empresa, tipo, nome, chave) VALUES
    ('EMP010', 'FORNECEDOR', '2MD', '2MD'),
    ('EMP010', 'FORNECEDOR', 'JEP DISTRIBUIDORA', 'JEP DISTRIBUIDORA'),
    ('EMP010', 'FORNECEDOR', 'LAUDEMIRO', 'LAUDEMIRO'),
    ('EMP010', 'FORNECEDOR', 'LUBRICENTER', 'LUBRICENTER'),
    ('EMP010', 'FORNECEDOR', 'RAFAEL 2MD', 'RAFAEL 2MD'),
    ('EMP010', 'MARCA', '2MD', '2MD'),
    ('EMP010', 'MARCA', 'DULUB', 'DULUB'),
    ('EMP010', 'MARCA', 'LUBRAX', 'LUBRAX'),
    ('EMP010', 'MARCA', 'RADIEX', 'RADIEX'),
    ('EMP010', 'PRODUTO', 'ADITIVO', 'ADITIVO'),
    ('EMP010', 'PRODUTO', 'ARLA', 'ARLA'),
    ('EMP010', 'PRODUTO', 'ATF', 'ATF'),
    ('EMP010', 'PRODUTO', 'DOT 3 200 ML', 'DOT 3 200 ML'),
    ('EMP010', 'PRODUTO', 'DOT 3 500 ML', 'DOT 3 500 ML'),
    ('EMP010', 'PRODUTO', 'DULUB MAX 3 TURBO 15W40', 'DULUB MAX 3 TURBO 15W40'),
    ('EMP010', 'PRODUTO', 'DULUB SUPREME 20W50', 'DULUB SUPREME 20W50'),
    ('EMP010', 'PRODUTO', 'HIPOIDE 90', 'HIPOIDE 90'),
    ('EMP010', 'PRODUTO', 'LUBRAX 2T', 'LUBRAX 2T'),
    ('EMP010', 'PRODUTO', 'LUBRAX 2T 500ML', 'LUBRAX 2T 500ML'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP AUTO 20W50 1', 'LUBRAX TOP AUTO 20W50 1'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP AUTO 20W50 SL- 24X1L', 'LUBRAX TOP AUTO 20W50 SL- 24X1L'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP MOTO 10W30', 'LUBRAX TOP MOTO 10W30'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP TURBO 15W-40 4L', 'LUBRAX TOP TURBO 15W-40 4L'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP TURBO 15W40 1', 'LUBRAX TOP TURBO 15W40 1'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP TURBO 15W40 CH-4 - BB20L', 'LUBRAX TOP TURBO 15W40 CH-4 - BB20L'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP TURBO 1L', 'LUBRAX TOP TURBO 1L'),
    ('EMP010', 'PRODUTO', 'LUBRAX TOP TURBO 20L', 'LUBRAX TOP TURBO 20L'),
    ('EMP010', 'PRODUTO', 'LUBRAX TRM GL-5 140', 'LUBRAX TRM GL-5 140'),
    ('EMP010', 'PRODUTO', 'OLEO FREIO BOSCH DOT-4 500ML', 'OLEO FREIO BOSCH DOT-4 500ML')
ON CONFLICT (cod_empresa, tipo, chave) DO NOTHING;

INSERT INTO suprimentos_lubrificantes_compras
    (cod_empresa, cod_filial, data_compra, data_entrega, id_fornecedor, id_produto, id_marca,
     quantidade, valor_total, observacao, nome_usuario)
SELECT 'EMP010', v.filial, v.compra::date, v.entrega::date, f.id_lubrificante_cadastro,
       p.id_lubrificante_cadastro, m.id_lubrificante_cadastro, v.qtd, v.valor, v.obs, 'Planilha'
FROM (VALUES
    (1, 6, '2026-11-13', '2026-11-18', 'LUBRICENTER', 'LUBRAX TOP AUTO 20W50 SL- 24X1L', 'LUBRAX', 24, 752.64, NULL),
    (2, 6, '2026-11-13', '2026-11-18', 'LUBRICENTER', 'LUBRAX 2T 500ML', 'LUBRAX', 40, 934.00, NULL),
    (3, 5, '2026-11-13', '2026-11-18', 'LUBRICENTER', 'LUBRAX TOP TURBO 20L', 'LUBRAX', 5, 501.07, NULL),
    (4, 5, '2026-11-13', '2026-11-18', 'LUBRICENTER', 'LUBRAX TOP TURBO 1L', 'LUBRAX', 24, 979.20, NULL),
    (5, 4, '2026-11-13', '2026-11-19', 'LUBRICENTER', 'LUBRAX 2T', 'LUBRAX', 40, 934.84, NULL),
    (6, 4, '2026-11-13', '2026-11-19', 'LUBRICENTER', 'LUBRAX TOP MOTO 10W30', 'LUBRAX', 24, 767.40, NULL),
    (7, 4, '2026-11-13', '2026-11-19', 'LUBRICENTER', 'LUBRAX TRM GL-5 140', 'LUBRAX', 24, 1108.09, NULL),
    (8, 4, '2026-11-13', '2026-11-19', 'LUBRICENTER', 'OLEO FREIO BOSCH DOT-4 500ML', 'LUBRAX', 20, 518.94, NULL),
    (9, 12, '2026-11-13', '2026-11-17', 'LUBRICENTER', 'LUBRAX TOP AUTO 20W50 1', 'LUBRAX', 48, 1504.00, NULL),
    (10, 12, '2026-11-13', '2026-11-17', 'LUBRICENTER', 'LUBRAX TOP TURBO 15W40 1', 'LUBRAX', 24, 979.20, NULL),
    (11, 12, '2026-11-13', '2026-11-17', 'LUBRICENTER', 'LUBRAX TOP TURBO 15W-40 4L', 'LUBRAX', 18, 2607.04, NULL),
    (12, 12, '2026-11-13', '2026-11-17', 'LUBRICENTER', 'LUBRAX TOP TURBO 15W40 CH-4 - BB20L', 'LUBRAX', 3, 1503.21, NULL),
    (13, 5, '2026-11-13', '2026-11-17', 'JEP DISTRIBUIDORA', 'ADITIVO', 'RADIEX', 48, 967.20, NULL),
    (14, 5, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'DULUB SUPREME 20W50', 'DULUB', 24, 490.00, NULL),
    (15, 5, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'ATF', 'DULUB', 24, 680.00, NULL),
    (16, 5, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'HIPOIDE 90', 'DULUB', 12, 295.00, NULL),
    (17, 5, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'DOT 3 200 ML', 'DULUB', 24, 150.00, NULL),
    (18, 5, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'DOT 3 500 ML', 'DULUB', 24, 290.00, 'Data da compra ajustada: na planilha estava 02/01/1900'),
    (19, 6, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'DULUB MAX 3 TURBO 15W40', 'DULUB', 48, 1152.00, NULL),
    (20, 6, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'ATF', 'DULUB', 48, 1359.84, NULL),
    (21, 6, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'DOT 3 200 ML', 'DULUB', 48, 150.00, NULL),
    (22, 6, '2026-11-13', '2026-11-19', 'LAUDEMIRO', 'DOT 3 500 ML', 'DULUB', 48, 290.00, NULL),
    (23, 23, '2026-11-13', '2026-11-25', 'LAUDEMIRO', 'ARLA', 'DULUB', 20, 1440.00, NULL),
    (24, 14, '2026-11-25', '2026-12-17', 'LAUDEMIRO', 'ARLA', 'DULUB', 20, 1440.00, NULL),
    (25, 16, '2026-11-25', NULL, 'LAUDEMIRO', 'ARLA', 'DULUB', 100, 3750.00, 'Conferir: na planilha, 100 un. a R$ 75,00 com total de R$ 3.750,00'),
    (26, 22, '2026-10-27', '2026-11-24', 'RAFAEL 2MD', 'ARLA', '2MD', 100, 6500.00, NULL),
    (27, 22, '2026-11-25', '2026-12-17', 'RAFAEL 2MD', 'ARLA', '2MD', 100, 6500.00, NULL),
    (28, 12, '2026-11-25', NULL, 'LAUDEMIRO', 'ARLA', 'DULUB', 30, 2250.00, NULL),
    (29, 20, '2026-11-25', NULL, 'LAUDEMIRO', 'ARLA', 'DULUB', 10, 750.00, NULL),
    (30, 22, '2026-12-17', NULL, '2MD', 'ARLA', '2MD', 200, 13000.00, 'Conferir: pode ser a soma das duas compras de 100 un. (27/10 e 25/11)')
) AS v (n, filial, compra, entrega, fornecedor, produto, marca, qtd, valor, obs)
JOIN suprimentos_lubrificantes_cadastros p
  ON p.cod_empresa = 'EMP010' AND p.tipo = 'PRODUTO' AND p.chave = v.produto
LEFT JOIN suprimentos_lubrificantes_cadastros f
  ON f.cod_empresa = 'EMP010' AND f.tipo = 'FORNECEDOR' AND f.chave = v.fornecedor
LEFT JOIN suprimentos_lubrificantes_cadastros m
  ON m.cod_empresa = 'EMP010' AND m.tipo = 'MARCA' AND m.chave = v.marca
WHERE NOT EXISTS (SELECT 1 FROM suprimentos_lubrificantes_compras
                  WHERE cod_empresa = 'EMP010' AND nome_usuario = 'Planilha')
ORDER BY v.n;
