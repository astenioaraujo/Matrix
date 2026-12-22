-- Uso e Consumo: quem aprovou a compra, em texto livre (22/12/2026). A tela já
-- traz "Pré-aprovado pelo orçamento"; as compras de antes ficam em branco.
ALTER TABLE suprimentos_compras ADD COLUMN IF NOT EXISTS aprovacao character varying;
