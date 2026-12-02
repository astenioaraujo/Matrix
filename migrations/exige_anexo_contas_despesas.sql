-- Logística → Despesas (02/12/2026): quais contas e descritivos obrigam anexo.
-- O anexo é obrigatório só quando a conta E o descritivo escolhidos estão marcados.
-- Nasce tudo marcado, menos a conta 2 (Diária) e os descritivos dela (Diária, Geral).
ALTER TABLE public.logistica_contas_despesas
    ADD COLUMN IF NOT EXISTS exige_anexo boolean NOT NULL DEFAULT true;
ALTER TABLE public.logistica_despesas_descritivos
    ADD COLUMN IF NOT EXISTS exige_anexo boolean NOT NULL DEFAULT true;

-- Carga inicial: rodar uma vez (repetir desfaz ajuste feito na tela na conta 2).
UPDATE public.logistica_contas_despesas SET exige_anexo = false, atualizado_em = now()
WHERE numero = 2;
UPDATE public.logistica_despesas_descritivos d SET exige_anexo = false, atualizado_em = now()
FROM public.logistica_contas_despesas c
WHERE c.id_conta_despesa = d.id_conta_despesa AND c.numero = 2;
