-- Liberar Descarrego de Empréstimo: liberação de PARTE da compra (21/12/2026).
--
-- Até aqui o empréstimo levava a compra inteira para a filial de destino
-- (uma compra, um destino). Agora cada liberação diz a quantidade: de uma
-- compra de 10.000 L, 5.000 vão para uma filial, e o resto fica com a
-- filial de origem ou é liberado para outra filial.
--
-- quantidade_liberada: os 66 empréstimos ativos e os 10 cancelados que já
-- existiam levavam a compra inteira, então recebem a quantidade comprada.
-- A soma liberada (ativa) de uma compra nunca passa da quantidade comprada
-- — conferido no servidor, com FOR UPDATE na compra.
--
-- O índice único passa a ser por compra × filial de destino: a mesma compra
-- pode estar emprestada para várias filiais ao mesmo tempo, uma linha por
-- destino (liberar de novo para o mesmo destino soma na linha existente).

BEGIN;

ALTER TABLE public.emprestimos_medicoes_descarregos
    ADD COLUMN IF NOT EXISTS quantidade_liberada numeric(14,2);

UPDATE public.emprestimos_medicoes_descarregos e
SET quantidade_liberada = cc.quantidade_comprada
FROM public.compras_combustiveis cc
WHERE cc.id_compra = e.id_compra
  AND e.quantidade_liberada IS NULL;

ALTER TABLE public.emprestimos_medicoes_descarregos
    ALTER COLUMN quantidade_liberada SET NOT NULL;

ALTER TABLE public.emprestimos_medicoes_descarregos
    DROP CONSTRAINT IF EXISTS ck_emprestimos_medicoes_quantidade;
ALTER TABLE public.emprestimos_medicoes_descarregos
    ADD CONSTRAINT ck_emprestimos_medicoes_quantidade CHECK (quantidade_liberada > 0);

DROP INDEX IF EXISTS public.uq_emprestimos_medicoes_descarregos_ativo;

CREATE UNIQUE INDEX IF NOT EXISTS uq_emprestimos_medicoes_descarregos_ativo_destino
    ON public.emprestimos_medicoes_descarregos (id_compra, cod_filial_destino)
    WHERE status = 'ATIVO';

COMMIT;
