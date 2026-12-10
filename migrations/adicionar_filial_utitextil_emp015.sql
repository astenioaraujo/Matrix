-- MUB (EMP015): a UTITEXTIL vira a filial 2. O que a Fábrica repassa a ela
-- é transferência entre filiais, não despesa (decisão do cliente, 08/12/2026).
-- No TOTVS esses repasses saem como "pagamento" de títulos da UTITEXTIL
-- (R$ 369 mil em 11/2026; R$ 209 mil pelo BB 21412-4).
--
-- A conta 7/3 estava sem nome (cópia do plano d'O Closet) e passa a ser
-- "Transferencias Entre Filiais". Só UPDATE de descrição: o trigger de
-- contas_gerenciais barra INSERT/DELETE e mudança de chave, não isso.
-- Idempotente.

BEGIN;

INSERT INTO public.filiais (cod_empresa, cod_filial, nome_filial, nome_filial_importacao, ativo)
SELECT 'EMP015', 2, 'Utitextil', 'UTITEXTIL', true
WHERE NOT EXISTS (
    SELECT 1 FROM public.filiais WHERE cod_empresa = 'EMP015' AND cod_filial = 2
);

UPDATE public.contas_gerenciais
   SET descricao = 'Transferencias Entre Filiais'
 WHERE cod_empresa = 'EMP015' AND cod_grupo = 7 AND cod_conta = 3
   AND descricao IS NULL;

COMMIT;
