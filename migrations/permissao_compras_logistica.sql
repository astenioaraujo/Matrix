-- Operações → Compras → Compras em Logística (23/12/2026)
--
-- Acompanhar Carregamentos visto por Compras/Operações: tela e código próprios
-- (routes/compras_logistica_routes.py), sobre os mesmos carregamentos da
-- Logística. Permissão separada da LOGISTICA/ACOMPANHAR_CARREGAMENTOS.
-- Concedida só à Heloísa (conceder_compras_logistica_heloisa.sql). Re-executável.

INSERT INTO public.permissoes_catalogo (sistema, opcao, descricao, ordem, ativo) VALUES
    ('OPERACOES', 'COMPRAS_ACOMPANHAR_CARREGAMENTOS', 'Compras em Logística: Acompanhar Carregamentos', 406, true)
ON CONFLICT DO NOTHING;
