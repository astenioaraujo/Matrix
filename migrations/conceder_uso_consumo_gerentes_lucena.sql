-- Uso e Consumo para os gerentes dos postos da EMP010 (22/12/2026): lançar as
-- compras e ver o Relatório Anual, só da própria filial (usuarios_filiais).
-- O Orçamento não entra: é da Heloísa.
-- RODAR SÓ DEPOIS DE PUBLICAR o recorte por filial: antes dele, as telas
-- mostram todos os postos a quem tem a permissão.
-- Re-executável: rodar de novo depois de criar um medicoesNN novo.
INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
SELECT u.id_usuario, 'EMP010', 'SUPRIMENTOS', p.opcao, TRUE
  FROM usuarios u
  JOIN usuarios_empresas ue ON ue.id_usuario = u.id_usuario AND ue.cod_empresa = 'EMP010'
 CROSS JOIN (VALUES ('MENU'), ('USO_CONSUMO'), ('COMPRAS_USO_CONSUMO'),
                    ('RELATORIO_ANUAL_USO_CONSUMO')) AS p(opcao)
 WHERE u.ativo AND u.email ILIKE 'medicoes%@lucena.com.br'
ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = TRUE;
