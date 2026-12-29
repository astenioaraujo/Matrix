-- 30 Set CZ (EMP012): compras e descarregos errados ou não lançados, achados em
-- Perdas e Sobras (29/12/2026). Conferidos com a medição do tanque e com as notas
-- pagas no fluxo de caixa (lancamentos_detalhamento, conta 2.01.01).
-- Cada passo só vale se o registro ainda está como foi visto; senão, erro e nada grava.
--
-- Estado anterior:
--   compra 3813 (AB, S500, 05/12): 5000 L, preço 0     | descarrego 4147: 5000 L
--   compra 3624 (SA, aditivada, 27/11): 4000 L a 5,016 | descarrego 3902: 4000 L
--   descarrego 3944 (AV, etanol): data 28/11/2026
--   descarrego 4802 (BH, gasolina comum): data 25/12/2026
--
-- O etanol de Santa Júlia de 05/12 está em lancar_etanol_santa_julia_emp012.sql.

BEGIN;

DO $$
DECLARE n integer; v_compra integer;
BEGIN
    -- AB: NF 235917 da Fan, R$ 17.370,00 = 3.000 L a 5,79; o gerente informou 2.975 L
    UPDATE compras_combustiveis
       SET quantidade_comprada = 3000, preco_unitario = 5.79, valor_comprado = 17370, atualizado_em = now()
     WHERE id_compra = 3813 AND cod_empresa = 'EMP012' AND quantidade_comprada = 5000 AND preco_unitario = 0;
    GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'compra 3813 mudou'; END IF;
    UPDATE descarregos_combustiveis SET quantidade_descarregada = 3000, atualizado_em = now()
     WHERE id_descarrego = 4147 AND id_compra = 3813 AND quantidade_descarregada = 5000;
    GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'descarrego 4147 mudou'; END IF;

    -- SA: NF 129067 da Fan, R$ 25.125,00 = 5.000 L a 5,025
    UPDATE compras_combustiveis
       SET quantidade_comprada = 5000, preco_unitario = 5.025, valor_comprado = 25125, atualizado_em = now()
     WHERE id_compra = 3624 AND cod_empresa = 'EMP012' AND quantidade_comprada = 4000;
    GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'compra 3624 mudou'; END IF;
    UPDATE descarregos_combustiveis SET quantidade_descarregada = 5000, atualizado_em = now()
     WHERE id_descarrego = 3902 AND id_compra = 3624 AND quantidade_descarregada = 4000;
    GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'descarrego 3902 mudou'; END IF;

    -- AV e BH: só a data do descarrego
    UPDATE descarregos_combustiveis SET data_descarrego = '2026-11-26', atualizado_em = now()
     WHERE id_descarrego = 3944 AND id_compra = 3631 AND data_descarrego = '2026-11-28';
    GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'descarrego 3944 mudou'; END IF;
    UPDATE descarregos_combustiveis SET data_descarrego = '2026-12-27', atualizado_em = now()
     WHERE id_descarrego = 4802 AND id_compra = 4587 AND data_descarrego = '2026-12-25';
    GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'descarrego 4802 mudou'; END IF;

    -- Santa Júlia, gasolina comum: só pode haver as compras já vistas
    SELECT count(*) INTO n FROM compras_combustiveis
     WHERE cod_empresa = 'EMP012' AND cod_filial = 10 AND btrim(cod_produto) = 'C1'
       AND data_compra IN ('2026-11-26', '2026-12-07');
    IF n <> 3 THEN RAISE EXCEPTION 'compras de Santa Júlia mudaram (%)', n; END IF;

    -- segunda nota de R$ 25.125,00 da Fan (NF 128998/128999), descarregada em 27/11
    INSERT INTO compras_combustiveis (cod_empresa, data_compra, cod_filial, cod_produto, id_fornecedor,
                                      quantidade_comprada, preco_unitario, valor_comprado, status)
    VALUES ('EMP012', '2026-11-26', 10, 'C1', 29, 5000, 5.025, 25125, 'FECHADA') RETURNING id_compra INTO v_compra;
    INSERT INTO descarregos_combustiveis (cod_empresa, data_descarrego, id_compra, cod_filial_descarga, cod_produto, quantidade_descarregada)
    VALUES ('EMP012', '2026-11-27', v_compra, 10, 'C1', 5000);

    -- uma das notas de R$ 25.000,00 da Fan pagas em 09/12 (NF 129693 a 129695), descarregada em 08/12
    INSERT INTO compras_combustiveis (cod_empresa, data_compra, cod_filial, cod_produto, id_fornecedor,
                                      quantidade_comprada, preco_unitario, valor_comprado, status)
    VALUES ('EMP012', '2026-12-07', 10, 'C1', 29, 5000, 5.00, 25000, 'FECHADA') RETURNING id_compra INTO v_compra;
    INSERT INTO descarregos_combustiveis (cod_empresa, data_descarrego, id_compra, cod_filial_descarga, cod_produto, quantidade_descarregada)
    VALUES ('EMP012', '2026-12-08', v_compra, 10, 'C1', 5000);
END $$;

COMMIT;
