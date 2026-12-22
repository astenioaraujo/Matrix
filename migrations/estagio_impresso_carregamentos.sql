-- Estágio "Impresso" (22/12/2026), entre Lançado e Pago. Re-executável.
-- Código 8 de propósito: os códigos 1 a 7 já estão gravados nos carregamentos e
-- no histórico. A ordem e o número da tela vêm de ESTAGIOS_CARREGAMENTO.
ALTER TABLE public.logistica_carregamentos DROP CONSTRAINT IF EXISTS ck_logistica_carregamentos_estagio;
ALTER TABLE public.logistica_carregamentos
    ADD CONSTRAINT ck_logistica_carregamentos_estagio CHECK (estagio BETWEEN 1 AND 8);
ALTER TABLE public.logistica_carregamentos_estagios
    DROP CONSTRAINT IF EXISTS logistica_carregamentos_estagios_estagio_check;
ALTER TABLE public.logistica_carregamentos_estagios
    ADD CONSTRAINT logistica_carregamentos_estagios_estagio_check CHECK (estagio BETWEEN 1 AND 8);

-- Última impressão (ou cópia) da folha, também de quem já passou de Impresso.
ALTER TABLE public.logistica_carregamentos ADD COLUMN IF NOT EXISTS impresso_em timestamp without time zone;
ALTER TABLE public.logistica_carregamentos ADD COLUMN IF NOT EXISTS id_usuario_impresso integer;
ALTER TABLE public.logistica_carregamentos ADD COLUMN IF NOT EXISTS nome_impresso character varying;
