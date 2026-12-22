-- Módulo Suprimentos (22/12/2026): botão no menu principal, entre Logística e
-- Compliance. Nenhuma permissão é concedida a ninguém.
INSERT INTO permissoes_catalogo (sistema, opcao, descricao, ordem, ativo) VALUES
    ('SUPRIMENTOS', 'MENU', 'Menu de Suprimentos', 2200, true),
    ('SUPRIMENTOS', 'USO_CONSUMO', 'Uso e Consumo', 2210, true)
ON CONFLICT DO NOTHING;
