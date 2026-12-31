from datetime import timedelta

def linhas_estoque(cur, cod_empresa, data_base, codigos_filiais=None):
    """Linhas da Consulta de Estoques (Operações) para uma data.

    Uma linha por filial × produto, com os valores em R$ que a tela mostra:
    `estoque_atual_rs` (medição de `data_base`), `compras_rs` e `transito_rs`
    (do dia anterior — é assim que a tela sempre exibiu). Extraído da rota
    para que a importação em Financeiro → Saldos puxe exatamente os mesmos
    números, sem uma segunda consulta que possa divergir com o tempo.

    `codigos_filiais=None` significa todas as filiais ativas da empresa.
    O cursor precisa ser RealDictCursor — as linhas voltam como dicionário.
    """
    data_anterior = data_base - timedelta(days=1)
    data_sel = data_base.isoformat()

    if codigos_filiais is None:
        filtro_filiais_sql = ""
        params_filiais = []
    else:
        filtro_filiais_sql = "AND f.cod_filial = ANY(%s)"
        params_filiais = [list(codigos_filiais)]

    sql = f"""
        WITH base AS (
            SELECT
                f.cod_filial,
                f.nome_filial,
                c.cod_produto,
                c.descricao AS produto,
                COALESCE(ct.capacidade_tanque, 0) AS capacidade_tanque
            FROM filiais f
            JOIN capacidade_tanques ct
              ON ct.cod_empresa = f.cod_empresa
             AND ct.cod_filial = f.cod_filial
            JOIN combustiveis c
              ON c.cod_empresa = ct.cod_empresa
             AND c.cod_produto = ct.cod_produto
            WHERE f.cod_empresa = %s
              AND f.ativo = TRUE
              AND COALESCE(ct.capacidade_tanque, 0) > 0
              {filtro_filiais_sql}
        ),

        medicao_anterior AS (
            SELECT
                cod_filial,
                cod_produto,
                SUM(COALESCE(quantidade_medida, 0)) AS medicao_anterior
            FROM medicoes
            WHERE cod_empresa = %s
              AND data_medicao = %s
            GROUP BY cod_filial, cod_produto
        ),

        vendas AS (
            SELECT
                cod_filial,
                CASE
                    WHEN POSITION('S10' IN txt) > 0 THEN 'C5'
                    WHEN POSITION('S500' IN txt) > 0 THEN 'C4'
                    WHEN POSITION('ADIT' IN txt) > 0 THEN 'C2'
                    WHEN POSITION('ETAN' IN txt) > 0 THEN 'C3'
                    WHEN POSITION('PODIUM' IN txt) > 0 THEN 'C6'
                    WHEN POSITION('GASOL' IN txt) > 0 THEN 'C1'
                    ELSE NULL
                END AS cod_produto,
                SUM(COALESCE(quantidade, 0)) AS vendas
            FROM (
                SELECT
                    cod_filial,
                    quantidade,
                    REGEXP_REPLACE(
                        UPPER(COALESCE(descricao, '')),
                        '[^A-Z0-9]',
                        '',
                        'g'
                    ) AS txt
                FROM vendas_diarias
                WHERE cod_empresa = %s
                AND data = %s
            ) vd
            GROUP BY
                cod_filial,
                CASE
                    WHEN POSITION('S10' IN txt) > 0 THEN 'C5'
                    WHEN POSITION('S500' IN txt) > 0 THEN 'C4'
                    WHEN POSITION('ADIT' IN txt) > 0 THEN 'C2'
                    WHEN POSITION('ETAN' IN txt) > 0 THEN 'C3'
                    WHEN POSITION('PODIUM' IN txt) > 0 THEN 'C6'
                    WHEN POSITION('GASOL' IN txt) > 0 THEN 'C1'
                    ELSE NULL
                END
        ),

        media_vendas AS (
            SELECT
                cod_filial,
                CASE
                    WHEN POSITION('S10' IN txt) > 0 THEN 'C5'
                    WHEN POSITION('S500' IN txt) > 0 THEN 'C4'
                    WHEN POSITION('ADIT' IN txt) > 0 THEN 'C2'
                    WHEN POSITION('ETAN' IN txt) > 0 THEN 'C3'
                    WHEN POSITION('PODIUM' IN txt) > 0 THEN 'C6'
                    WHEN POSITION('GASOL' IN txt) > 0 THEN 'C1'
                    ELSE NULL
                END AS cod_produto,

                SUM(COALESCE(quantidade, 0))
                / NULLIF(COUNT(DISTINCT data), 0) AS media_vendas_dia

            FROM (
                SELECT
                    cod_filial,
                    quantidade,
                    data,
                    REGEXP_REPLACE(
                        UPPER(COALESCE(descricao, '')),
                        '[^A-Z0-9]',
                        '',
                        'g'
                    ) AS txt
                FROM vendas_diarias
                WHERE cod_empresa = %s
                AND data >= %s
                AND data <= %s
                -- Venda extra (Vendas → Informar Vendas Extras) é avulsa: entra
                -- nas vendas do dia, mas não na média que estima o giro.
                AND NOT venda_extra
            ) vd

            GROUP BY
                cod_filial,
                CASE
                    WHEN POSITION('S10' IN txt) > 0 THEN 'C5'
                    WHEN POSITION('S500' IN txt) > 0 THEN 'C4'
                    WHEN POSITION('ADIT' IN txt) > 0 THEN 'C2'
                    WHEN POSITION('ETAN' IN txt) > 0 THEN 'C3'
                    WHEN POSITION('PODIUM' IN txt) > 0 THEN 'C6'
                    WHEN POSITION('GASOL' IN txt) > 0 THEN 'C1'
                    ELSE NULL
                END
        ),

        compras_dia AS (
            SELECT
                cod_filial,
                cod_produto,
                SUM(COALESCE(quantidade_comprada, 0)) AS compras,
                SUM(COALESCE(valor_comprado, 0)) AS compras_rs
            FROM compras_combustiveis
            WHERE cod_empresa = %s
              AND data_compra = %s
              AND cod_filial IS NOT NULL
            GROUP BY cod_filial, cod_produto
        ),

        transito AS (
            SELECT
                cc.cod_filial,
                cc.cod_produto,
                SUM(
                    COALESCE(cc.quantidade_comprada, 0)
                    - COALESCE(d.total_descarregado, 0)
                ) AS estoque_transito
            FROM compras_combustiveis cc
            LEFT JOIN (
                SELECT
                    id_compra,
                    cod_empresa,
                    SUM(COALESCE(quantidade_descarregada, 0)) AS total_descarregado
                FROM descarregos_combustiveis
                WHERE cod_empresa = %s
                GROUP BY id_compra, cod_empresa
            ) d
              ON d.cod_empresa = cc.cod_empresa
             AND d.id_compra = cc.id_compra
            WHERE cc.cod_empresa = %s
              AND cc.data_compra < %s
              AND cc.cod_filial IS NOT NULL
              AND COALESCE(cc.status, 'ABERTA') = 'ABERTA'
            GROUP BY cc.cod_filial, cc.cod_produto
        ),

        -- Descarrego para venda extra (combustível vendido direto da carga)
        -- conta como entrada no posto DA VENDA, na data dela (obrigatoriamente
        -- a do descarrego): a venda extra já sai do tanque desse posto como
        -- qualquer venda, e sem esta entrada o dia fecharia com uma sobra do
        -- tamanho da carga. Entra e sai no mesmo dia: efeito zero no estoque.
        -- Coligada continua fora (o combustível não é nosso).
        descarregos AS (
            SELECT
                COALESCE(d.cod_filial_descarga, ve.cod_filial) AS cod_filial,
                d.cod_produto,
                SUM(COALESCE(d.quantidade_descarregada, 0)) AS descarregos
            FROM descarregos_combustiveis d
            LEFT JOIN vendas_diarias ve ON ve.id = d.id_venda_extra
            WHERE d.cod_empresa = %s
              AND d.data_descarrego = %s
              AND (d.cod_filial_descarga IS NOT NULL OR d.id_venda_extra IS NOT NULL)
            GROUP BY 1, d.cod_produto
        ),

        medicao_atual AS (
            SELECT
                cod_filial,
                cod_produto,
                SUM(COALESCE(quantidade_medida, 0)) AS medicao_atual
            FROM medicoes
            WHERE cod_empresa = %s
              AND data_medicao = %s
            GROUP BY cod_filial, cod_produto
        ),

        ultima_compra AS (
            SELECT DISTINCT ON (cod_filial, cod_produto)
                cod_filial,
                cod_produto,
                COALESCE(preco_unitario, 0) AS preco_ultima_compra
            FROM compras_combustiveis
            WHERE cod_empresa = %s
              AND data_compra <= %s
              AND cod_filial IS NOT NULL
            ORDER BY cod_filial, cod_produto, data_compra DESC, id_compra DESC
        ),

        -- Filial sem compra própria (posto novo, carga comprada por outro
        -- posto): vale o preço da compra que foi descarregada nela.
        ultimo_descarrego AS (
            SELECT DISTINCT ON (d.cod_filial_descarga, d.cod_produto)
                d.cod_filial_descarga AS cod_filial,
                d.cod_produto,
                cc.preco_unitario AS preco_descarregado
            FROM descarregos_combustiveis d
            JOIN compras_combustiveis cc
              ON cc.cod_empresa = d.cod_empresa
             AND cc.id_compra = d.id_compra
            WHERE d.cod_empresa = %s
              AND d.data_descarrego <= %s
              AND d.cod_filial_descarga IS NOT NULL
              AND COALESCE(cc.preco_unitario, 0) > 0
            ORDER BY d.cod_filial_descarga, d.cod_produto,
                     d.data_descarrego DESC, d.id_descarrego DESC
        ),

        preco_data AS (
            SELECT DISTINCT ON (cod_produto)
                cod_produto,
                COALESCE(preco_compra, 0) AS preco_tabela
            FROM precos_compra
            WHERE cod_empresa = %s
            AND data_preco <= %s
            AND COALESCE(preco_compra, 0) > 0  -- campo em branco na tela grava 0
            ORDER BY cod_produto, data_preco DESC
        ),

        ultima_compra_empresa AS (
            SELECT DISTINCT ON (cod_produto)
                cod_produto,
                COALESCE(preco_unitario, 0) AS preco_empresa
            FROM compras_combustiveis
            WHERE cod_empresa = %s
              AND data_compra <= %s
              AND cod_filial IS NOT NULL
              AND COALESCE(preco_unitario, 0) > 0
            ORDER BY cod_produto, data_compra DESC, id_compra DESC
        )

        SELECT
            b.cod_filial,
            b.nome_filial,
            b.cod_produto,
            b.produto,
            b.capacidade_tanque,

            COALESCE(ma.medicao_anterior, 0) AS medicao_anterior,
            (ma.medicao_anterior IS NOT NULL) AS teve_medicao_anterior,
            COALESCE(v.vendas, 0) AS vendas,
            COALESCE(mv.media_vendas_dia, 0) AS media_vendas_dia,
            COALESCE(cd.compras, 0) AS compras,
            COALESCE(t.estoque_transito, 0) AS estoque_transito,
            COALESCE(ds.descarregos, 0) AS descarregos,

            (
                COALESCE(ma.medicao_anterior, 0)
                - COALESCE(v.vendas, 0)
                + COALESCE(cd.compras, 0)
                + COALESCE(t.estoque_transito, 0)
                + COALESCE(ds.descarregos, 0)
            ) AS estoque_calculado,

            COALESCE(mat.medicao_atual, 0) AS medicao_atual,

            COALESCE(NULLIF(uc.preco_ultima_compra, 0), ud.preco_descarregado, pd.preco_tabela, uce.preco_empresa, 0) AS preco_ultima_compra,

            COALESCE(mat.medicao_atual, 0)
            * COALESCE(NULLIF(uc.preco_ultima_compra, 0), ud.preco_descarregado, pd.preco_tabela, uce.preco_empresa, 0) AS estoque_atual_rs,
            CASE
                -- sem medição do dia anterior (1ª medição do posto, recém
                -- implantado): não há base pra calcular perda/sobra, zera.
                WHEN ma.medicao_anterior IS NULL THEN 0
                ELSE (
                    COALESCE(mat.medicao_atual, 0)
                    - (
                        COALESCE(ma.medicao_anterior, 0)
                        + COALESCE(ds.descarregos, 0)
                        - COALESCE(v.vendas, 0)
                    )
                )
                * COALESCE(NULLIF(uc.preco_ultima_compra, 0), ud.preco_descarregado, pd.preco_tabela, uce.preco_empresa, 0)
            END AS perda_sobra_rs,

            COALESCE(cd.compras_rs, 0) AS compras_rs,

            COALESCE(t.estoque_transito, 0)
            * COALESCE(NULLIF(uc.preco_ultima_compra, 0), ud.preco_descarregado, pd.preco_tabela, uce.preco_empresa, 0) AS transito_rs

        FROM base b

        LEFT JOIN medicao_anterior ma
          ON ma.cod_filial = b.cod_filial
         AND ma.cod_produto = b.cod_produto

        LEFT JOIN vendas v
          ON v.cod_filial = b.cod_filial
         AND v.cod_produto = b.cod_produto

        LEFT JOIN media_vendas mv
          ON mv.cod_filial = b.cod_filial
         AND mv.cod_produto = b.cod_produto

        LEFT JOIN compras_dia cd
          ON cd.cod_filial = b.cod_filial
         AND cd.cod_produto = b.cod_produto

        LEFT JOIN transito t
          ON t.cod_filial = b.cod_filial
         AND t.cod_produto = b.cod_produto

        LEFT JOIN descarregos ds
          ON ds.cod_filial = b.cod_filial
         AND ds.cod_produto = b.cod_produto

        LEFT JOIN medicao_atual mat
          ON mat.cod_filial = b.cod_filial
         AND mat.cod_produto = b.cod_produto

        LEFT JOIN ultima_compra uc
          ON uc.cod_filial = b.cod_filial
         AND uc.cod_produto = b.cod_produto

        LEFT JOIN ultimo_descarrego ud
          ON ud.cod_filial = b.cod_filial
         AND ud.cod_produto = b.cod_produto

        LEFT JOIN preco_data pd
          ON pd.cod_produto = b.cod_produto

        LEFT JOIN ultima_compra_empresa uce
          ON uce.cod_produto = b.cod_produto

        ORDER BY b.cod_filial, b.cod_produto
    """

    params = (
        [cod_empresa]
        + params_filiais
        + [
            cod_empresa, data_anterior,  # medicao_anterior

            cod_empresa, data_anterior,  # vendas

            cod_empresa,
            data_base - timedelta(days=7),
            data_anterior,               # media_vendas

            cod_empresa, data_anterior,  # compras_dia

            cod_empresa,                 # transito subquery
            cod_empresa, data_anterior,  # transito

            cod_empresa, data_anterior,  # descarregos

            cod_empresa, data_sel,       # medicao_atual

            cod_empresa, data_anterior,  # ultima_compra

            cod_empresa, data_anterior,  # ultimo_descarrego

            cod_empresa, data_sel,       # preco_data

            cod_empresa, data_anterior,  # ultima_compra_empresa
        ]
    )


    cur.execute(sql, params)
    return cur.fetchall() or []


# Cada indicador de Saldos marcado com `origem_estoque` puxa uma destas colunas.
COLUNA_POR_ORIGEM = {
    "COMPRA": "compras_rs",
    "TRANSITO": "transito_rs",
    "ESTOQUE": "estoque_atual_rs",
    # Perdas e Sobras vai para o bloco Valores Informados, não para um
    # indicador de recebível — mas sai da mesma Consulta de Estoques.
    "PERDA_SOBRA": "perda_sobra_rs",
}


def compras_sem_tanque_rs(cur, cod_empresa, data_base, codigos_filiais):
    """Compra e trânsito, em R$, de produto que a filial comprou sem ter tanque.

    `linhas_estoque` parte dos tanques da filial; a carga comprada por um posto
    para descarregar em outro (Santana compra etanol para Paratibe) não tem
    linha lá e sumia da importação de Saldos. Mesmas datas de `linhas_estoque`:
    compra do dia anterior a `data_base` e, em trânsito, o saldo aberto das
    compras antes dele, pelo preço da própria compra.
    """
    data_anterior = data_base - timedelta(days=1)
    cur.execute("""
        SELECT cc.cod_filial,
               COALESCE(SUM(cc.valor_comprado)
                   FILTER (WHERE cc.data_compra = %s), 0) AS compras_rs,
               COALESCE(SUM((COALESCE(cc.quantidade_comprada, 0) - COALESCE(d.total, 0))
                            * COALESCE(cc.preco_unitario, 0))
                   FILTER (WHERE cc.data_compra < %s
                             AND COALESCE(cc.status, 'ABERTA') = 'ABERTA'), 0) AS transito_rs
          FROM compras_combustiveis cc
          LEFT JOIN (
                SELECT id_compra, SUM(COALESCE(quantidade_descarregada, 0)) AS total
                  FROM descarregos_combustiveis
                 WHERE cod_empresa = %s
                 GROUP BY id_compra
          ) d ON d.id_compra = cc.id_compra
         WHERE cc.cod_empresa = %s
           AND cc.cod_filial = ANY(%s)
           AND cc.data_compra <= %s
           AND NOT EXISTS (
                SELECT 1
                  FROM capacidade_tanques ct
                  JOIN combustiveis c
                    ON c.cod_empresa = ct.cod_empresa AND c.cod_produto = ct.cod_produto
                 WHERE ct.cod_empresa = cc.cod_empresa
                   AND ct.cod_filial = cc.cod_filial
                   AND ct.cod_produto = cc.cod_produto
                   AND COALESCE(ct.capacidade_tanque, 0) > 0
           )
         GROUP BY cc.cod_filial
    """, (data_anterior, data_anterior, cod_empresa, cod_empresa,
          list(codigos_filiais), data_anterior))
    return cur.fetchall() or []


def totais_estoque_rs(cur, cod_empresa, data_base, codigos_filiais):
    """Total em R$ por filial, por origem (COMPRA/TRANSITO/ESTOQUE).

    Compra e trânsito incluem o produto sem tanque na filial, que a Consulta
    de Estoques não mostra (ver `compras_sem_tanque_rs`).
    """
    totais = {int(f): {origem: 0.0 for origem in COLUNA_POR_ORIGEM} for f in codigos_filiais}

    for linha in linhas_estoque(cur, cod_empresa, data_base, codigos_filiais):
        filial = totais.get(int(linha["cod_filial"]))
        if filial is None:
            continue
        for origem, coluna in COLUNA_POR_ORIGEM.items():
            filial[origem] += float(linha.get(coluna) or 0)

    for linha in compras_sem_tanque_rs(cur, cod_empresa, data_base, codigos_filiais):
        filial = totais.get(int(linha["cod_filial"]))
        if filial is not None:
            filial["COMPRA"] += float(linha["compras_rs"] or 0)
            filial["TRANSITO"] += float(linha["transito_rs"] or 0)

    return totais


# Origens que dependem da medição de `data_base`. Compra e Trânsito saem das
# compras do dia anterior e não precisam dela.
ORIGENS_COM_MEDICAO = {"ESTOQUE", "PERDA_SOBRA"}


def tanques_sem_medicao(cur, cod_empresa, data_base, codigos_filiais):
    """Filial × produto com tanque e sem medição em `data_base`.

    Sem medição, `linhas_estoque` devolve estoque zero — e a importação em
    Saldos gravaria esse zero calada (foi o que aconteceu em 05/11/2026: oito
    postos lançaram a medição depois da importação). Devolve
    [{"nome_filial", "produtos": [..], "todos", "em_operacao"}] na ordem das
    filiais — `todos` quando o posto não mediu tanque nenhum.

    `em_operacao` é False no posto que ainda não abriu: até `data_base` nunca
    mediu e antes dela nunca vendeu nem recebeu carga. Esse só gera aviso, não
    impede a importação (ver separar_sem_operacao).
    """
    cur.execute("""
        SELECT DISTINCT f.cod_filial, f.nome_filial, c.cod_produto, c.descricao AS produto,
               EXISTS (
                SELECT 1 FROM medicoes m
                 WHERE m.cod_empresa = f.cod_empresa
                   AND m.cod_filial = f.cod_filial
                   AND m.cod_produto = ct.cod_produto
                   AND m.data_medicao = %s
               ) AS medido,
               (EXISTS (
                SELECT 1 FROM medicoes m
                 WHERE m.cod_empresa = f.cod_empresa
                   AND m.cod_filial = f.cod_filial
                   AND m.data_medicao <= %s
               ) OR EXISTS (
                SELECT 1 FROM vendas_diarias v
                 WHERE v.cod_empresa = f.cod_empresa
                   AND v.cod_filial = f.cod_filial
                   AND v.data < %s
               ) OR EXISTS (
                SELECT 1 FROM descarregos_combustiveis d
                 WHERE d.cod_empresa = f.cod_empresa
                   AND d.cod_filial_descarga = f.cod_filial
                   AND d.data_descarrego < %s
               )) AS em_operacao
          FROM filiais f
          JOIN capacidade_tanques ct
            ON ct.cod_empresa = f.cod_empresa AND ct.cod_filial = f.cod_filial
          JOIN combustiveis c
            ON c.cod_empresa = ct.cod_empresa AND c.cod_produto = ct.cod_produto
         WHERE f.cod_empresa = %s
           AND f.ativo = TRUE
           AND COALESCE(ct.capacidade_tanque, 0) > 0
           AND f.cod_filial = ANY(%s)
         ORDER BY f.cod_filial, c.cod_produto
    """, (data_base, data_base, data_base, data_base, cod_empresa, list(codigos_filiais)))

    filiais = {}
    for linha in cur.fetchall():
        item = filiais.setdefault(linha["cod_filial"], {
            "nome_filial": linha["nome_filial"], "produtos": [], "todos": True,
            "em_operacao": linha["em_operacao"],
        })
        if linha["medido"]:
            item["todos"] = False
        else:
            item["produtos"].append(linha["produto"])
    return [f for f in filiais.values() if f["produtos"]]


def separar_sem_operacao(faltas):
    """(faltas que impedem a importação, nomes dos postos que ainda não operam)."""
    return (
        [f for f in faltas if f["em_operacao"]],
        [f["nome_filial"] for f in faltas if not f["em_operacao"]],
    )


def msg_postos_sem_operacao(nomes):
    """Aviso dos postos ignorados na importação; None se não houver."""
    if not nomes:
        return None
    return f"Ainda sem operação, ficam com zero: {', '.join(nomes)}."


def msg_tanques_sem_medicao(faltas, data_base):
    """Mensagem de recusa da importação, com os postos que faltam."""
    postos = ", ".join(
        f["nome_filial"] if f["todos"] else f"{f['nome_filial']} ({', '.join(f['produtos'])})"
        for f in faltas
    )
    return (
        f"Falta a medição de {data_base.strftime('%d/%m/%Y')} em: {postos}. "
        "Importe depois que esses postos lançarem a medição — sem ela o estoque entraria zerado."
    )
