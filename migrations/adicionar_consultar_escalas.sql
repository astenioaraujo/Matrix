-- Separa Escalas de Trabalho em duas opções de permissão: quem gera/edita
-- (RH/ESCALAS, já existia) e quem só consulta (RH/CONSULTAR_ESCALAS) — essa
-- segunda é pra liberar aos chefes de pista, restritos aos postos deles
-- via usuarios_filiais (mesma regra de acesso já usada em outras telas).
INSERT INTO permissoes_catalogo (sistema, opcao, descricao, ordem, ativo) VALUES
    ('RH', 'CONSULTAR_ESCALAS', 'Consultar Escalas de Trabalho', 1091, true)
ON CONFLICT (sistema, opcao) DO NOTHING;
