-- Lucena (EMP010): três postos novos (29/12/2026), numeração dada pelo cliente.
-- nome_filial_importacao segue o padrão dos demais (maiúsculas, sem acento) e
-- precisa ser conferido com o "Filial:" do primeiro relatório do WebPostos.
-- Só o cadastro: CNPJ, área, tanques, bicos, acessos e metas ficam à parte.
-- Idempotente.

BEGIN;

INSERT INTO public.filiais (cod_empresa, cod_filial, nome_filial, nome_filial_importacao, ativo)
VALUES ('EMP010', 29, 'Olinda II',     'OLINDA II',     true),
       ('EMP010', 30, 'Vista Serrana', 'VISTA SERRANA', true),
       ('EMP010', 31, 'Jericó',        'JERICO',        true)
ON CONFLICT (cod_empresa, cod_filial) DO NOTHING;

COMMIT;
