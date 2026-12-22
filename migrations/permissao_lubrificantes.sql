-- Suprimentos → Lubrificantes (22/12/2026): o menu e as suas duas opções.
-- Não concedidas a ninguém.
INSERT INTO permissoes_catalogo (sistema, opcao, descricao, ordem, ativo) VALUES
    ('SUPRIMENTOS', 'LUBRIFICANTES', 'Lubrificantes', 2300, true),
    ('SUPRIMENTOS', 'COMPRAS_LUBRIFICANTES', 'Lubrificantes - Lançamento de Compras', 2310, true),
    ('SUPRIMENTOS', 'RELATORIO_ANUAL_LUBRIFICANTES', 'Lubrificantes - Relatório Anual', 2320, true)
ON CONFLICT DO NOTHING;
