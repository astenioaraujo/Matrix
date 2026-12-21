-- Usuárias da MUB (EMP015): Mariana, Yasmin, Raissa e Silvana (18/12/2026).
--
-- Perfil 'consulta' e todas as filiais da MUB, como a tela Novo Usuário faz.
-- Acesso: Moda e Financeiro (decisão do Astênio, 18/12/2026), só as telas de
-- consulta com dados na MUB — sem importar, excluir nem cadastrar.
--
-- A senha nasce INUTILIZÁVEL ('!' não é um hash válido — o login recusa).
-- Quem a define é o Astênio, na tela de Usuários: senha não passa por
-- migration nem por repositório. Re-executável.

BEGIN;

INSERT INTO usuarios (nome, email, senha_hash, tipo_global, ativo, tipo)
VALUES ('Mariana', 'mariana@mub.com.br', '!', 'normal', TRUE, 'usuario'),
       ('Yasmin',  'yasmin@mub.com.br',  '!', 'normal', TRUE, 'usuario'),
       ('Raissa',  'raissa@mub.com.br',  '!', 'normal', TRUE, 'usuario'),
       ('Silvana', 'silvana@mub.com.br', '!', 'normal', TRUE, 'usuario')
ON CONFLICT (email) DO NOTHING;

INSERT INTO usuarios_empresas (id_usuario, cod_empresa, perfil_empresa, ativo)
SELECT id_usuario, 'EMP015', 'consulta', TRUE
FROM usuarios
WHERE email IN ('mariana@mub.com.br', 'yasmin@mub.com.br', 'raissa@mub.com.br', 'silvana@mub.com.br')
ON CONFLICT (id_usuario, cod_empresa) DO NOTHING;

INSERT INTO usuarios_filiais (id_usuario, cod_empresa, cod_filial, ativo)
SELECT u.id_usuario, f.cod_empresa, f.cod_filial, TRUE
FROM usuarios u CROSS JOIN filiais f
WHERE u.email IN ('mariana@mub.com.br', 'yasmin@mub.com.br', 'raissa@mub.com.br', 'silvana@mub.com.br')
  AND f.cod_empresa = 'EMP015'
ON CONFLICT (id_usuario, cod_empresa, cod_filial) DO NOTHING;

INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT u.id_usuario, 'EMP015', p.sistema, p.opcao, TRUE
FROM usuarios u
CROSS JOIN (VALUES
    ('VENDAS', 'MENU'),
    ('VENDAS', 'MENU_MODA'),
    ('VENDAS', 'CONSULTAR_MODA_FATURAMENTO'),
    ('FINANCEIRO', 'MENU'),
    ('FINANCEIRO', 'MENU_FLUXO_CAIXA'),
    ('FINANCEIRO', 'MATRICIAL'),
    ('FINANCEIRO', 'MATRICIAL_ANUAL'),
    ('FINANCEIRO', 'MATRICIAL_DETALHADO'),
    ('FINANCEIRO', 'VARIACOES')
) AS p(sistema, opcao)
WHERE u.email IN ('mariana@mub.com.br', 'yasmin@mub.com.br', 'raissa@mub.com.br', 'silvana@mub.com.br')
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO NOTHING;

COMMIT;
