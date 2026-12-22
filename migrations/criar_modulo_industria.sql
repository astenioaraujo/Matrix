-- Módulo Indústria (22/12/2026): botão no menu principal, entre Suprimentos e
-- Compliance. Nenhuma permissão é concedida a ninguém.
INSERT INTO permissoes_catalogo (sistema, opcao, descricao, ordem, ativo) VALUES
    ('INDUSTRIA', 'MENU', 'Menu da Indústria', 2400, true),
    ('INDUSTRIA', 'RESULTADO', 'Resultado', 2410, true)
ON CONFLICT DO NOTHING;
