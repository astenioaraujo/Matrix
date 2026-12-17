-- Pagar Carregamentos (17/12/2026)
--
-- O financeiro abre o QR Code do pedido (imagem ou texto), paga no sistema do
-- banco e cola aqui a imagem do comprovante. Ter comprovante = pago. Sem
-- comprovante, "forçar pagamento" marca pago do mesmo jeito (pago_forcado).
-- "Pago" não é coluna: é comprovante_imagem preenchido OU pago_forcado.
-- A imagem vai para o Storage (bucket logistica-comprovantes).
-- Re-executável.

ALTER TABLE public.logistica_carregamentos
    ADD COLUMN IF NOT EXISTS comprovante_imagem character varying,
    ADD COLUMN IF NOT EXISTS pago_forcado boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS pago_em timestamp without time zone,
    ADD COLUMN IF NOT EXISTS id_usuario_pago integer,
    ADD COLUMN IF NOT EXISTS nome_pago character varying;

INSERT INTO public.permissoes_catalogo (sistema, opcao, descricao, ordem, ativo)
VALUES ('LOGISTICA', 'PAGAR_CARREGAMENTOS', 'Pagar Carregamentos (comprovante de pagamento)', 2017, true)
ON CONFLICT DO NOTHING;
