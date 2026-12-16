-- Variações do Fluxo de Caixa — permissão própria (FINANCEIRO/VARIACOES, 580), 15/12/2026.
--
-- A rota /variacoes só conferia se havia sessão aberta: qualquer usuário logado
-- entrava pelo endereço. Agora exige VARIACOES (superusuário passa por bypass).
-- Decisão do Astênio: quem tem o Matricial (FINANCEIRO/MATRICIAL) também tem
-- Variações. Re-executável — rodar de novo depois de conceder o Matricial a
-- alguém propaga a permissão.

INSERT INTO public.usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT m.id_usuario, m.cod_empresa, 'FINANCEIRO', 'VARIACOES', TRUE
FROM public.usuarios_permissoes m
WHERE m.sistema = 'FINANCEIRO' AND m.opcao = 'MATRICIAL' AND m.ativo
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao)
DO UPDATE SET ativo = TRUE;
