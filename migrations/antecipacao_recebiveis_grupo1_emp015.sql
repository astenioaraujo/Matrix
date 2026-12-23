-- MUB (EMP015): Antecipação de Recebíveis passa a ser entrada operacional
-- (pedido do cliente, 23/12/2026). A conta 1/11, que estava sem nome e sem
-- lançamento, vira "Antecipação de Recebíveis" e recebe tudo o que estava na
-- 2/14: 19 lançamentos e 120 linhas de detalhamento, R$ 4.786.208,88.
--
-- Só UPDATE de descrição em contas_gerenciais (o trigger barra INSERT/DELETE).
-- A 2/14 continua no cadastro, vazia. Idempotente.
-- Para desfazer: levar a 1/11 de volta à 2/14 nas duas tabelas.

BEGIN;

UPDATE public.contas_gerenciais
   SET descricao = 'Antecipação de Recebíveis'
 WHERE cod_empresa = 'EMP015' AND cod_grupo = 1 AND cod_conta = 11
   AND COALESCE(TRIM(descricao), '') = '';

UPDATE public.lancamentos
   SET grupo = 1, conta = 11
 WHERE cod_empresa = 'EMP015' AND grupo = 2 AND conta = 14;

UPDATE public.lancamentos_detalhamento
   SET grupo = '1', conta = '11', atualizado_em = now()
 WHERE cod_empresa = 'EMP015' AND grupo = '2' AND conta = '14';

COMMIT;
