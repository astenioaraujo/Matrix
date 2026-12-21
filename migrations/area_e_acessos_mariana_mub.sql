-- MUB (EMP015): Area I com todas as filiais, e a Mariana com os mesmos acessos
-- da Ellen (30 Set CZ, EMP012) — pedido do Astênio, 18/12/2026.
--
-- Copia as permissões ATIVAS da Ellen e acrescenta o acesso por área de Caixas
-- e de Saldos (consultar e alterar), como o dela. O que a Mariana já tinha
-- (Moda) continua. Depende de criar_usuarias_mub.sql. Re-executável.

BEGIN;

INSERT INTO areas (cod_empresa, nome_area, ativo)
SELECT 'EMP015', 'Area I', TRUE
WHERE NOT EXISTS (SELECT 1 FROM areas WHERE cod_empresa = 'EMP015');

INSERT INTO areas_filiais (cod_empresa, id_area, cod_filial, ordem)
SELECT f.cod_empresa, a.id_area, f.cod_filial, f.cod_filial
FROM filiais f
JOIN areas a ON a.cod_empresa = f.cod_empresa AND a.nome_area = 'Area I'
WHERE f.cod_empresa = 'EMP015'
ON CONFLICT (cod_empresa, cod_filial) DO NOTHING;

-- mesmo perfil da Ellen na empresa
UPDATE usuarios_empresas ue
SET perfil_empresa = e.perfil_empresa
FROM usuarios m, usuarios el, usuarios_empresas e
WHERE m.email = 'mariana@mub.com.br'
  AND el.email = 'ellen@30setembro.com.br'
  AND e.id_usuario = el.id_usuario AND e.cod_empresa = 'EMP012'
  AND ue.id_usuario = m.id_usuario AND ue.cod_empresa = 'EMP015';

INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT m.id_usuario, 'EMP015', p.sistema, p.opcao, TRUE
FROM usuarios m, usuarios el
JOIN usuarios_permissoes p ON p.id_usuario = el.id_usuario
WHERE m.email = 'mariana@mub.com.br'
  AND el.email = 'ellen@30setembro.com.br'
  AND p.cod_empresa = 'EMP012' AND p.ativo
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = TRUE;

INSERT INTO caixas_acessos (cod_empresa, id_usuario, id_area, pode_consultar, pode_alterar)
SELECT 'EMP015', m.id_usuario, a.id_area, TRUE, TRUE
FROM usuarios m JOIN areas a ON a.cod_empresa = 'EMP015' AND a.nome_area = 'Area I'
WHERE m.email = 'mariana@mub.com.br'
ON CONFLICT DO NOTHING;

INSERT INTO usuarios_areas_saldos (cod_empresa, id_usuario, id_area, ativo, pode_consultar, pode_alterar)
SELECT 'EMP015', m.id_usuario, a.id_area, TRUE, TRUE, TRUE
FROM usuarios m JOIN areas a ON a.cod_empresa = 'EMP015' AND a.nome_area = 'Area I'
WHERE m.email = 'mariana@mub.com.br'
ON CONFLICT (cod_empresa, id_usuario, id_area)
DO UPDATE SET ativo = TRUE, pode_consultar = TRUE, pode_alterar = TRUE;

COMMIT;
