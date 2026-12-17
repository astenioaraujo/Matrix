-- QR Code do pedido no carregamento (17/12/2026)
--
-- Em Acompanhar Carregamentos, quem acompanha cola (área de transferência)
-- a imagem do QR Code e/ou o texto dele (o "copia e cola"). Ter um dos dois
-- é o que marca que o pedido foi feito — não há coluna de "feito", é derivado.
-- A imagem vai para o Storage (bucket logistica-qrcodes); aqui fica o caminho.
-- Re-executável.

ALTER TABLE public.logistica_carregamentos
    ADD COLUMN IF NOT EXISTS qr_texto text,
    ADD COLUMN IF NOT EXISTS qr_imagem character varying,
    ADD COLUMN IF NOT EXISTS qr_em timestamp without time zone,
    ADD COLUMN IF NOT EXISTS id_usuario_qr integer,
    ADD COLUMN IF NOT EXISTS nome_qr character varying;
