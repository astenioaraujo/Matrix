-- Cria a empresa EMP015 (MUB — Moda Util Brasil), confecção que usa o TOTVS Moda.
-- Primeiro código livre depois da EMP014 (arquivada). Idempotente.
--
-- Os grupos gerenciais (1 a 7) são globais; só as contas são por empresa.
-- O plano de contas é cópia do da EMP013 (O Closet), o mais próximo de moda
-- (grupo 3 conta 1 = "Fornecedores", não "Combustiveis"). As descrições se
-- ajustam depois na tela de Contas Gerenciais.
--
-- contas_gerenciais tem trigger que bloqueia INSERT: desligado só durante a
-- carga, na mesma transação.

BEGIN;

INSERT INTO public.empresas (nome_fantasia, cod_empresa)
SELECT 'MUB', 'EMP015'
WHERE NOT EXISTS (SELECT 1 FROM public.empresas WHERE cod_empresa = 'EMP015');

INSERT INTO public.filiais (cod_empresa, cod_filial, nome_filial, ativo)
SELECT 'EMP015', 1, 'Fábrica', true
WHERE NOT EXISTS (
    SELECT 1 FROM public.filiais WHERE cod_empresa = 'EMP015' AND cod_filial = 1
);

ALTER TABLE contas_gerenciais DISABLE TRIGGER trg_bloquear_insert_delete_contas_gerenciais;

INSERT INTO contas_gerenciais (cod_empresa, cod_grupo, cod_conta, descricao, projetar)
SELECT 'EMP015', o.cod_grupo, o.cod_conta, o.descricao, o.projetar
  FROM contas_gerenciais o
 WHERE o.cod_empresa = 'EMP013'
   AND NOT EXISTS (SELECT 1 FROM contas_gerenciais d
                    WHERE d.cod_empresa = 'EMP015'
                      AND d.cod_grupo = o.cod_grupo AND d.cod_conta = o.cod_conta);

ALTER TABLE contas_gerenciais ENABLE TRIGGER trg_bloquear_insert_delete_contas_gerenciais;

-- Parâmetros de visualização de Saldos: tudo desligado (padrão fora da EMP010)
INSERT INTO public.saldos_configuracoes (cod_empresa, mostrar_recebiveis, mostrar_variacoes, mostrar_valores_informados)
VALUES ('EMP015', false, false, false)
ON CONFLICT (cod_empresa) DO NOTHING;

COMMIT;
