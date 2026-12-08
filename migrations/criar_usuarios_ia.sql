-- Usuários de inteligência artificial: Muse, ChatGPT e Claude (07/12/2026).
--
-- Usuários comuns (tipo_global 'normal'), com TODAS as opções do catálogo de
-- permissões, todas as filiais e todas as áreas de Saldos na Lucena (EMP010)
-- e na 30 Set CZ (EMP012) — pedido do Astênio: as IAs também lançam, não só
-- consultam. O perfil na empresa é 'operador', não 'admin': assim elas não
-- entram na administração de usuários (criar usuário, trocar senha de outro).
--
-- A senha nasce INUTILIZÁVEL ('!' não é um hash válido — o login recusa).
-- Quem define as senhas é o próprio Astênio, fora daqui: a senha não passa
-- por migration nem por repositório.
--
-- Re-executável: rodar de novo acrescenta permissão/filial/área nova que
-- tenha surgido desde a última vez e reativa o que estiver desativado.

BEGIN;

INSERT INTO usuarios (nome, email, senha_hash, tipo_global, ativo, tipo)
VALUES ('Muse',    'muse@inovai.com.br',    '!', 'normal', TRUE, 'usuario'),
       ('ChatGPT', 'chatgpt@inovai.com.br', '!', 'normal', TRUE, 'usuario'),
       ('Claude',  'claude@inovai.com.br',  '!', 'normal', TRUE, 'usuario')
ON CONFLICT (email) DO NOTHING;

WITH ia AS (
    SELECT id_usuario FROM usuarios
    WHERE email IN ('muse@inovai.com.br', 'chatgpt@inovai.com.br', 'claude@inovai.com.br')
), emp AS (
    SELECT unnest(ARRAY['EMP010', 'EMP012']) AS cod_empresa
)
INSERT INTO usuarios_empresas (id_usuario, cod_empresa, perfil_empresa, ativo)
SELECT ia.id_usuario, emp.cod_empresa, 'operador', TRUE
FROM ia CROSS JOIN emp
ON CONFLICT (id_usuario, cod_empresa) DO UPDATE SET ativo = TRUE;

WITH ia AS (
    SELECT id_usuario FROM usuarios
    WHERE email IN ('muse@inovai.com.br', 'chatgpt@inovai.com.br', 'claude@inovai.com.br')
), emp AS (
    SELECT unnest(ARRAY['EMP010', 'EMP012']) AS cod_empresa
)
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT ia.id_usuario, emp.cod_empresa, pc.sistema, pc.opcao, TRUE
FROM ia CROSS JOIN emp CROSS JOIN permissoes_catalogo pc
WHERE pc.ativo
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = TRUE;

WITH ia AS (
    SELECT id_usuario FROM usuarios
    WHERE email IN ('muse@inovai.com.br', 'chatgpt@inovai.com.br', 'claude@inovai.com.br')
)
INSERT INTO usuarios_filiais (id_usuario, cod_empresa, cod_filial, ativo)
SELECT ia.id_usuario, f.cod_empresa, f.cod_filial, TRUE
FROM ia CROSS JOIN filiais f
WHERE f.cod_empresa IN ('EMP010', 'EMP012')
ON CONFLICT (id_usuario, cod_empresa, cod_filial) DO UPDATE SET ativo = TRUE;

WITH ia AS (
    SELECT id_usuario FROM usuarios
    WHERE email IN ('muse@inovai.com.br', 'chatgpt@inovai.com.br', 'claude@inovai.com.br')
)
INSERT INTO usuarios_areas_saldos (cod_empresa, id_usuario, id_area, ativo, pode_consultar, pode_alterar)
SELECT a.cod_empresa, ia.id_usuario, a.id_area, TRUE, TRUE, TRUE
FROM ia CROSS JOIN areas a
WHERE a.cod_empresa IN ('EMP010', 'EMP012')
  AND COALESCE(a.ativo, TRUE)
ON CONFLICT (cod_empresa, id_usuario, id_area) DO UPDATE
   SET ativo = TRUE, pode_consultar = TRUE, pode_alterar = TRUE;

COMMIT;
