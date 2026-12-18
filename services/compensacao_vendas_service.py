"""Venda que o WebPostos lançou no dia errado (só para Perdas e Sobras).

Às vezes o WebPostos joga a venda de um dia no dia vizinho: em 30/11/2026 a
gasolina comum de São José do Bonfim veio zerada e 01/12 veio com a venda dos
dois dias. Em Perdas e Sobras isso vira uma falta num dia e uma sobra igual no
outro e, na virada do mês, uma não compensa a outra.

O posto informa a venda do dia na medição da manhã seguinte
(`medicoes.quantidade_vendida`). Quando a venda do WebPostos não bate com a do
posto num dia, mas a SOMA de dois dias seguidos bate, o erro é só de divisão:
vale a divisão do posto, mantendo a soma do WebPostos.

Nada é gravado: `vendas_diarias`, metas e prêmios não mudam, e a compensação
some sozinha se o WebPostos for corrigido e reimportado.
"""
from datetime import date, timedelta

# Diferença mínima, em litros, entre WebPostos e posto para olhar o dia.
DIFERENCA_MINIMA = 100.0
# Folga da soma dos dois dias: 5 litros ou 0,5%, o que for maior.
TOLERANCIA_LITROS = 5.0
TOLERANCIA_PERCENTUAL = 0.005
# Perdas e Sobras não calcula até esta data (início das medições).
ULTIMO_DIA_SEM_CALCULO = date(2026, 6, 1)


def compensacoes_de_venda(cur, cod_empresa, data_ini, data_fim):
    """Ajustes para as medições de data_ini a data_fim (inclusive).

    Devolve {(cod_filial, cod_produto, dia_da_medicao): {"litros", "texto"}};
    `litros` soma-se à perda/sobra daquele dia. O cursor é RealDictCursor.
    """
    # O par pode ter uma ponta fora do período (a outra caiu no mês vizinho).
    ini, fim = data_ini - timedelta(days=2), data_fim + timedelta(days=2)
    cur.execute(
        """
        WITH vendas AS (
            -- mesma regra de palavra-chave da consulta de Perdas e Sobras
            SELECT cod_filial, data,
                   CASE
                       WHEN POSITION('S10' IN txt) > 0 THEN 'C5'
                       WHEN POSITION('S500' IN txt) > 0 THEN 'C4'
                       WHEN POSITION('ADIT' IN txt) > 0 THEN 'C2'
                       WHEN POSITION('ETAN' IN txt) > 0 THEN 'C3'
                       WHEN POSITION('GASOL' IN txt) > 0 THEN 'C1'
                   END AS cod_produto,
                   SUM(COALESCE(quantidade, 0)) AS total,
                   SUM(CASE WHEN venda_extra THEN 0 ELSE COALESCE(quantidade, 0) END) AS webpostos
            FROM (
                SELECT cod_filial, data, quantidade, venda_extra,
                       REGEXP_REPLACE(UPPER(COALESCE(descricao, '')), '[^A-Z0-9]', '', 'g') AS txt
                FROM vendas_diarias
                WHERE cod_empresa = %(emp)s AND data BETWEEN %(ini)s AND %(fim)s
            ) vd
            GROUP BY 1, 2, 3
        ),
        descarregos AS (
            SELECT COALESCE(d.cod_filial_descarga, ve.cod_filial) AS cod_filial,
                   d.cod_produto, d.data_descarrego AS data,
                   SUM(COALESCE(d.quantidade_descarregada, 0)) AS total
            FROM descarregos_combustiveis d
            LEFT JOIN vendas_diarias ve ON ve.id = d.id_venda_extra
            WHERE d.cod_empresa = %(emp)s
              AND (d.cod_filial_descarga IS NOT NULL OR d.id_venda_extra IS NOT NULL)
              AND d.data_descarrego BETWEEN %(ini)s AND %(fim)s
            GROUP BY 1, 2, 3
        )
        SELECT m.cod_filial, m.cod_produto, m.data_medicao AS dia,
               m.quantidade_vendida AS posto,
               COALESCE(v.webpostos, 0) AS webpostos,
               m.quantidade_medida - (ma.quantidade_medida + COALESCE(d.total, 0)
                                      - COALESCE(v.total, 0)) AS perda_sobra
        FROM medicoes m
        JOIN medicoes ma
          ON ma.cod_empresa = m.cod_empresa AND ma.cod_filial = m.cod_filial
         AND ma.cod_produto = m.cod_produto AND ma.data_medicao = m.data_medicao - 1
        LEFT JOIN vendas v
          ON v.cod_filial = m.cod_filial AND v.cod_produto = m.cod_produto
         AND v.data = m.data_medicao - 1
        LEFT JOIN descarregos d
          ON d.cod_filial = m.cod_filial AND d.cod_produto = m.cod_produto
         AND d.data = m.data_medicao - 1
        WHERE m.cod_empresa = %(emp)s
          AND m.data_medicao BETWEEN %(ini)s AND %(fim)s
          AND m.data_medicao > %(corte)s
          AND m.quantidade_medida IS NOT NULL
          AND ma.quantidade_medida IS NOT NULL
        ORDER BY m.cod_filial, m.cod_produto, m.data_medicao
        """,
        {"emp": cod_empresa, "ini": ini, "fim": fim, "corte": ULTIMO_DIA_SEM_CALCULO},
    )
    linhas = cur.fetchall() or []

    ajustes = {}
    i = 0
    while i < len(linhas) - 1:
        a, b = linhas[i], linhas[i + 1]
        litros = _litros_a_mover(a, b)
        if litros is None:
            i += 1
            continue
        dia_a, dia_b = (x["dia"] - timedelta(days=1) for x in (a, b))
        texto = (
            f"Venda compensada: o WebPostos lançou {_br(a['webpostos'])} L em {dia_a:%d/%m} "
            f"e {_br(b['webpostos'])} L em {dia_b:%d/%m}; o posto informou "
            f"{_br(a['posto'])} L e {_br(b['posto'])} L."
        )
        for linha, delta in ((a, litros), (b, -litros)):
            if data_ini <= linha["dia"] <= data_fim:
                chave = (linha["cod_filial"], linha["cod_produto"], linha["dia"])
                ajustes[chave] = {"litros": delta, "texto": texto}
        i += 2  # um dia entra num par só
    return ajustes


def _litros_a_mover(a, b):
    """Litros que saem do segundo dia para o primeiro, ou None se não é o caso."""
    if (a["cod_filial"], a["cod_produto"]) != (b["cod_filial"], b["cod_produto"]):
        return None
    if b["dia"] - a["dia"] != timedelta(days=1):
        return None
    posto_a, posto_b = float(a["posto"] or 0), float(b["posto"] or 0)
    web_a, web_b = float(a["webpostos"]), float(b["webpostos"])
    if posto_a <= 0 or posto_b <= 0:
        return None  # o posto não informou a venda
    litros = posto_a - web_a
    if abs(litros) <= DIFERENCA_MINIMA:
        return None
    soma = posto_a + posto_b
    if abs(web_a + web_b - soma) > max(TOLERANCIA_LITROS, TOLERANCIA_PERCENTUAL * soma):
        return None
    # O tanque tem que confirmar o posto: a diferença dos dois dias diminui.
    ps_a, ps_b = float(a["perda_sobra"]), float(b["perda_sobra"])
    if abs(ps_a + litros) + abs(ps_b - litros) >= abs(ps_a) + abs(ps_b):
        return None
    return litros


def _br(valor):
    return f"{float(valor or 0):,.2f}".replace(",", "_").replace(".", ",").replace("_", ".")
