-- Contas bancárias da MUB (EMP015) para Saldos, tiradas dos extratos usados no
-- fluxo de caixa de 2026 (18/12/2026). Mesmo desenho da 30 Set CZ: uma linha
-- por banco e, separada, a aplicação dele. O cadastro é da empresa; a filial
-- que não usa o banco lança zero. Nenhuma filial tem duas contas no mesmo banco:
--
--   BB ag 2870-3 ..... Fábrica 21412-4 · Loja São José 22409-X ·
--                      Loja CCAB Sul/Petrópolis 22867-2 · Outlet 24210-1
--   Itaú ag 0382 ..... Fábrica 25059-5 · Loja São José 99740-1
--   Santander ag 4543  Fábrica 13005722-6
--   Bradesco ag 5874 . Utitextil 592525-8
--
-- Re-executável.

INSERT INTO contas_bancarias (cod_empresa, banco, ordem, ativo)
SELECT 'EMP015', v.banco, v.ordem, TRUE
FROM (VALUES
    ('BB', 10), ('BB APLICAÇÃO', 20),
    ('ITAÚ', 30), ('ITAÚ APLICAÇÃO', 40),
    ('SANTANDER', 50), ('SANTANDER APLICAÇÃO', 60),
    ('BRADESCO', 70), ('BRADESCO APLICAÇÃO', 80)
) AS v(banco, ordem)
WHERE NOT EXISTS (
    SELECT 1 FROM contas_bancarias c
    WHERE c.cod_empresa = 'EMP015' AND c.banco = v.banco
);
