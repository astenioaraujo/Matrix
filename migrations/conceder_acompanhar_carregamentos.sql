-- Acompanhar Carregamentos vai para quem já tem Montar Carregamentos
-- (LOGISTICA/CARREGAMENTOS), em cada empresa. Re-executável: rodar de novo
-- depois de dar Montar Carregamentos a alguém.
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT id_usuario, cod_empresa, 'LOGISTICA', 'ACOMPANHAR_CARREGAMENTOS', true
FROM usuarios_permissoes
WHERE sistema = 'LOGISTICA' AND opcao = 'CARREGAMENTOS' AND ativo
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = true;
