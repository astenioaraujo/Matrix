-- Relatório Anual de Uso e Consumo (22/12/2026). Não concedida a ninguém.
INSERT INTO permissoes_catalogo (sistema, opcao, descricao, ordem, ativo) VALUES
    ('SUPRIMENTOS', 'RELATORIO_ANUAL_USO_CONSUMO', 'Uso e Consumo - Relatório Anual', 2240, true)
ON CONFLICT DO NOTHING;
