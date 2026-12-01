-- Fardamentos: etapa "comprado" entre o pedido e o envio (01/12/2026).
--
-- O RH compra e só depois manda ao posto. Sem esta etapa a Sugestão de
-- Compra continuava pedindo o que já tinha sido comprado e ainda estava
-- parado no RH. Agora: pedido → comprado (data/hora, quem comprou) →
-- enviado (data/hora, quem enviou). Só se envia o que foi comprado.

ALTER TABLE public.fardamentos_pedidos_itens
    ADD COLUMN IF NOT EXISTS comprado          boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS comprado_em       timestamp without time zone,
    ADD COLUMN IF NOT EXISTS comprado_por      character varying,
    ADD COLUMN IF NOT EXISTS id_usuario_compra integer;

-- enviado sem comprado não existe
UPDATE public.fardamentos_pedidos_itens
   SET comprado = true, comprado_em = enviado_em, comprado_por = enviado_por
 WHERE enviado AND NOT comprado;

ALTER TABLE public.fardamentos_pedidos_itens
    DROP CONSTRAINT IF EXISTS ck_fardamentos_itens_envio_comprado;
ALTER TABLE public.fardamentos_pedidos_itens
    ADD CONSTRAINT ck_fardamentos_itens_envio_comprado CHECK (NOT enviado OR comprado);

UPDATE public.permissoes_catalogo
   SET descricao = 'Sugestão e Marcação de Compra de Fardamentos'
 WHERE sistema = 'RH' AND opcao = 'COMPRA_FARDAMENTOS';
