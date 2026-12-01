-- Metas de dezembro/2026 da EMP010 (Lucena) para 3 postos novos que ainda
-- não tinham nenhuma meta lançada: Ribeira (25), Paratibe (26) e
-- Boqueirão (27). Pedido do cliente, 30/11/2026.
--
-- Jaguaribe, Olinda e Belo Mar (Jaboatão) foram pedidos na mesma remessa mas
-- não entraram aqui: não têm cadastro em `filiais` ainda (nem na EMP010 nem
-- em nenhuma outra empresa) — decisão de deixar pendente até o cadastro ser
-- feito.
INSERT INTO vendas_metas (cod_empresa, cod_filial, ano, mes, meta_quantidade)
VALUES
    ('EMP010', 25, 2026, 12,  40000),  -- Ribeira
    ('EMP010', 26, 2026, 12, 150000),  -- Paratibe
    ('EMP010', 27, 2026, 12, 180000)   -- Boqueirão
ON CONFLICT (cod_empresa, cod_filial, ano, mes)
DO UPDATE SET meta_quantidade = EXCLUDED.meta_quantidade, atualizado_em = now();
