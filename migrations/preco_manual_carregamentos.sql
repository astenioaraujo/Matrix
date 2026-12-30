-- Montar Carregamentos: o valor unitário pode ser alterado à mão (30/12/2026).
-- TRUE = digitado pelo usuário: vale o que está em preco_unitario.
-- FALSE = segue o preço de compra do dia do pedido (precos_compra).
ALTER TABLE public.logistica_carregamentos_itens
    ADD COLUMN IF NOT EXISTS preco_manual boolean NOT NULL DEFAULT false;
