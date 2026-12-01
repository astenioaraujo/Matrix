-- Logística → Despesas: descritivo genérico "Geral" em toda conta (01/12/2026),
-- para nenhuma conta ficar sem opção no seletor. Primeiro da lista (ordem 5).
-- Re-executável: conta que já tem "Geral" não ganha outro.
INSERT INTO logistica_despesas_descritivos (cod_empresa, id_conta_despesa, nome, ordem)
SELECT c.cod_empresa, c.id_conta_despesa, 'Geral', 5
FROM logistica_contas_despesas c
WHERE NOT EXISTS (
    SELECT 1 FROM logistica_despesas_descritivos d
    WHERE d.cod_empresa = c.cod_empresa
      AND d.id_conta_despesa = c.id_conta_despesa
      AND upper(btrim(d.nome)) = 'GERAL'
);
