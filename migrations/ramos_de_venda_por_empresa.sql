-- O que cada empresa vende (18/12/2026): quais portas do menu de Vendas ela tem.
-- Não há tela: muda-se aqui no banco. Empresa sem linha, ou coluna no padrão,
-- tem todas as portas (a permissão do usuário continua valendo por cima).
-- Re-executável.

ALTER TABLE public.vendas_parametros
    ADD COLUMN IF NOT EXISTS opera_combustiveis boolean NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS opera_eletropostos boolean NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS opera_moda boolean NOT NULL DEFAULT true;

INSERT INTO public.vendas_parametros
    (cod_empresa, opera_combustiveis, opera_eletropostos, opera_moda)
VALUES
    ('EMP010', true,  false, false),  -- Lucena
    ('EMP012', true,  true,  false),  -- 30 Set CZ
    ('EMP015', false, false, true)    -- MUB
ON CONFLICT (cod_empresa) DO UPDATE SET
    opera_combustiveis = EXCLUDED.opera_combustiveis,
    opera_eletropostos = EXCLUDED.opera_eletropostos,
    opera_moda = EXCLUDED.opera_moda,
    atualizado_em = now();
