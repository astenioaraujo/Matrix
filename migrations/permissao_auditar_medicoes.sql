-- Auditar Medições (Operações → Perdas e Sobras), 29/12/2026.
-- Não concedida a ninguém: só superusuário, até o cliente dizer quem usa.
INSERT INTO public.permissoes_catalogo (sistema, opcao, descricao, ordem, ativo)
SELECT 'OPERACOES', 'AUDITAR_MEDICOES', 'Auditar Medições', 482, true
 WHERE NOT EXISTS (
     SELECT 1 FROM public.permissoes_catalogo
      WHERE sistema = 'OPERACOES' AND opcao = 'AUDITAR_MEDICOES');
