-- Carregamento ABERTO / FECHADO (16/12/2026).
-- A tela passou a gravar o próprio carregamento a cada alteração (Ajax): ele
-- nasce ABERTO e pode ter linha incompleta. "Fechar carregamento" confere tudo
-- (datas, veículo, motorista, distribuidora, posto, produto, quantidade, preço
-- do dia e código do posto) e só então fecha; fechado pode ser reaberto.
-- Substitui o rascunho por usuário (criar_logistica_carregamentos_rascunhos.sql).
-- Re-executável.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = 'logistica_carregamentos'
                      AND column_name = 'situacao') THEN
        ALTER TABLE public.logistica_carregamentos
            ADD COLUMN situacao character varying NOT NULL DEFAULT 'ABERTO',
            ADD COLUMN fechado_em timestamp without time zone,
            ADD COLUMN id_usuario_fechamento integer,
            ADD COLUMN nome_fechamento character varying;
        -- Os de antes: com data de carregamento (os reais de setembro, nº 1 a 7
        -- da EMP010) nascem fechados; os em teste (nº 8 e 9), abertos.
        UPDATE public.logistica_carregamentos
           SET situacao = 'FECHADO', fechado_em = atualizado_em
         WHERE data_carregamento IS NOT NULL;
    END IF;
END $$;

-- linha de carregamento aberto pode estar incompleta
ALTER TABLE public.logistica_carregamentos_itens
    ALTER COLUMN cod_filial DROP NOT NULL,
    ALTER COLUMN cod_produto DROP NOT NULL,
    ALTER COLUMN quantidade DROP NOT NULL,
    ALTER COLUMN preco_unitario DROP NOT NULL;

-- O rascunho por usuário saiu: a tela grava o próprio carregamento. Os
-- rascunhos que existiam (1, do nº 8) foram aplicados ao carregamento antes.
DROP TABLE IF EXISTS public.logistica_carregamentos_rascunhos;
