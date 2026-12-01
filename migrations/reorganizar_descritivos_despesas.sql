-- Logística → Despesas (01/12/2026), pedido do cliente:
--  * "Geral" passa a ser a ÚLTIMA opção de cada conta (ordem 1000);
--  * Arla sai de Gerais (8) e vai para Combustível (3), depois do Diesel Comum;
--  * Lubrificação sai de Gerais (8) e vai para Manutenção - Peças (5)
--    (primeiro foi para Mão de Obra; o cliente corrigiu no mesmo dia).
-- Despesas já lançadas com esses descritivos acompanham a conta nova.
UPDATE logistica_despesas_descritivos
SET ordem = 1000, atualizado_em = now()
WHERE upper(btrim(nome)) = 'GERAL';

UPDATE logistica_despesas_descritivos d
SET id_conta_despesa = c.id_conta_despesa, ordem = 30, atualizado_em = now()
FROM logistica_contas_despesas c, logistica_contas_despesas origem
WHERE origem.id_conta_despesa = d.id_conta_despesa AND origem.numero = 8
  AND c.cod_empresa = d.cod_empresa AND c.numero = 3
  AND upper(btrim(d.nome)) = 'ARLA';

UPDATE logistica_despesas_descritivos d
SET id_conta_despesa = c.id_conta_despesa, ordem = 20, atualizado_em = now()
FROM logistica_contas_despesas c, logistica_contas_despesas origem
WHERE origem.id_conta_despesa = d.id_conta_despesa AND origem.numero IN (4, 8)
  AND c.cod_empresa = d.cod_empresa AND c.numero = 5
  AND upper(btrim(d.nome)) = 'LUBRIFICAÇÃO';

UPDATE logistica_despesas l
SET id_conta_despesa = d.id_conta_despesa, atualizado_em = now()
FROM logistica_despesas_descritivos d
WHERE d.id_descritivo = l.id_descritivo AND l.id_conta_despesa <> d.id_conta_despesa;
