-- Botão "Liberar Descarrego de Empréstimo" em Operações → Medições (30/11/2026).
--
-- Tela nova para quem decide um empréstimo de descarrego entre filiais no
-- controle do gerente (ver migrations/criar_emprestimos_medicoes_descarregos.sql).
-- Não é concedida automaticamente a quem já informa medições: essa tela
-- exige visão de mais de uma filial (quem empresta e quem recebe), público
-- diferente do gerente do posto.

BEGIN;

INSERT INTO permissoes_catalogo (sistema, opcao, descricao, ordem, ativo)
SELECT 'OPERACOES', 'LIBERAR_EMPRESTIMOS_MEDICAO', 'Liberar Descarrego de Empréstimo (Medições)', 535, true
WHERE NOT EXISTS (
    SELECT 1 FROM permissoes_catalogo
    WHERE sistema = 'OPERACOES' AND opcao = 'LIBERAR_EMPRESTIMOS_MEDICAO'
);

COMMIT;
