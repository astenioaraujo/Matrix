-- 30 Set CZ (EMP012), Santa Júlia: etanol descarregado em 05/12/2026 e não lançado.
-- O gerente informou 4.057 L às 9h45 (ligados à compra 3793, já toda descarregada na
-- véspera) e o tanque confirma. Fornecedor (Vale Verde) e preço confirmados pelo
-- Astênio em 29/12/2026. Data da compra = véspera do descarrego.
-- Não duplica: recusa se já houver descarrego de etanol no posto em 05/12.

BEGIN;

DO $$
DECLARE v_compra integer;
BEGIN
    IF EXISTS (SELECT 1 FROM descarregos_combustiveis
                WHERE cod_empresa = 'EMP012' AND cod_filial_descarga = 10
                  AND btrim(cod_produto) = 'C3' AND data_descarrego = '2026-12-05') THEN
        RAISE EXCEPTION 'já existe descarrego de etanol em Santa Júlia em 05/12';
    END IF;
    INSERT INTO compras_combustiveis (cod_empresa, data_compra, cod_filial, cod_produto, id_fornecedor,
                                      quantidade_comprada, preco_unitario, valor_comprado, status)
    VALUES ('EMP012', '2026-12-04', 10, 'C3', 7, 4000, 3.75, 15000, 'FECHADA') RETURNING id_compra INTO v_compra;
    INSERT INTO descarregos_combustiveis (cod_empresa, data_descarrego, id_compra, cod_filial_descarga, cod_produto, quantidade_descarregada)
    VALUES ('EMP012', '2026-12-05', v_compra, 10, 'C3', 4000);
END $$;

COMMIT;
