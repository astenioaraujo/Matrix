-- Maria Clara (98, EMP012 — 30 Set CZ): acessos (22/12/2026, pedido do Astênio).
--
-- Todas as filiais e a SOMA do que as colegas da EMP012 podem fazer:
-- Cieide (58), Ellen (59), Cinthia (60), Andrya (61), Leillianny (63),
-- Camila (65), Sheila (71), Nayara (72), Clécia (74) e Andreyza (80).
-- Inclui o acesso às áreas de Saldos e Caixas (o maior nível entre elas).
-- Fica de fora o que nenhuma delas tem, e também RH e Treinamentos. Re-executável.

BEGIN;

INSERT INTO usuarios_filiais (id_usuario, cod_empresa, cod_filial, ativo)
SELECT 98, cod_empresa, cod_filial, TRUE
FROM filiais WHERE cod_empresa = 'EMP012'
ON CONFLICT (id_usuario, cod_empresa, cod_filial) DO UPDATE SET ativo = TRUE;

INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT DISTINCT 98, 'EMP012', p.sistema, p.opcao, TRUE
FROM usuarios_permissoes p
JOIN permissoes_catalogo c ON c.sistema = p.sistema AND c.opcao = p.opcao AND c.ativo
WHERE p.cod_empresa = 'EMP012' AND p.ativo
  AND p.sistema NOT IN ('RH', 'TREINAMENTOS')
  AND p.id_usuario IN (58, 59, 60, 61, 63, 65, 71, 72, 74, 80)
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = TRUE;

-- RH e Treinamentos ficam de fora (decisão do Astênio, 22/12/2026).
UPDATE usuarios_permissoes SET ativo = FALSE
WHERE id_usuario = 98 AND cod_empresa = 'EMP012'
  AND sistema IN ('RH', 'TREINAMENTOS') AND ativo;

INSERT INTO usuarios_areas_saldos (cod_empresa, id_usuario, id_area, ativo, pode_consultar, pode_alterar)
SELECT 'EMP012', 98, id_area, TRUE, bool_or(pode_consultar), bool_or(pode_alterar)
FROM usuarios_areas_saldos
WHERE cod_empresa = 'EMP012' AND ativo
  AND id_usuario IN (58, 59, 60, 61, 63, 65, 71, 72, 74, 80)
GROUP BY id_area
ON CONFLICT (cod_empresa, id_usuario, id_area) DO UPDATE
SET ativo = TRUE, pode_consultar = EXCLUDED.pode_consultar, pode_alterar = EXCLUDED.pode_alterar;

INSERT INTO caixas_acessos (cod_empresa, id_usuario, id_area, pode_consultar, pode_alterar)
SELECT 'EMP012', 98, a.id_area, bool_or(a.pode_consultar), bool_or(a.pode_alterar)
FROM caixas_acessos a
WHERE a.cod_empresa = 'EMP012'
  AND a.id_usuario IN (58, 59, 60, 61, 63, 65, 71, 72, 74, 80)
  AND NOT EXISTS (SELECT 1 FROM caixas_acessos x
                  WHERE x.cod_empresa = 'EMP012' AND x.id_usuario = 98 AND x.id_area = a.id_area)
GROUP BY a.id_area;

COMMIT;
