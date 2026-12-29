"""Compensações de Perdas e Sobras: venda no dia errado e medição errada.

1) Venda que o WebPostos lançou no dia errado

Às vezes o WebPostos joga a venda de um dia no dia vizinho: em 30/11/2026 a
gasolina comum de São José do Bonfim veio zerada e 01/12 veio com a venda dos
dois dias. Em Perdas e Sobras isso vira uma falta num dia e uma sobra igual no
outro e, na virada do mês, uma não compensa a outra.

O posto informa a venda do dia na medição da manhã seguinte
(`medicoes.quantidade_vendida`). Quando a venda do WebPostos não bate com a do
posto num dia, mas a SOMA de dois dias seguidos bate, o erro é só de divisão:
vale a divisão do posto, mantendo a soma do WebPostos.

2) Medição repetida
Em 17/12/2026 a Ribeira digitou na gasolina comum os mesmos 3.374 L do dia 15
(no dia 16 eram 2.715 L, sem descarrego): sobra de 1.210 L num dia e falta de
1.227 L no outro. Quando a medição repete exatamente a de dois dias antes e o
dia seguinte desfaz a diferença, o dia repetido fica zerado e o que restar dos
dois vai para o dia seguinte.

3) Medição fora da linha
Em 21/12/2026 Paratibe digitou a medição de domingo (20/12) da gasolina comum
como 10.021 L, quando o tanque devia ter uns 11.521 L: falta de 1.500 L no dia
20 e sobra de 1.474 L no dia 21. A medição não repete nenhuma outra, então a
regra 2 não a pega. Quando a diferença de um dia passa de 500 L e o dia
seguinte desfaz pelo menos 90% dela, vale o mesmo da regra 2: o dia fica
zerado e o resto vai para o dia seguinte. O limite é maior que o da regra 2
para não alisar a oscilação comum de horário de medição (100 a 300 L).

Nada é gravado: `medicoes`, `vendas_diarias`, metas e prêmios não mudam, e a compensação
some sozinha se o WebPostos for corrigido e reimportado.
"""
from datetime import date, timedelta

# Diferença mínima, em litros, entre WebPostos e posto para olhar o dia.
DIFERENCA_MINIMA = 100.0
# Folga da soma dos dois dias: 5 litros ou 0,5%, o que for maior.
TOLERANCIA_LITROS = 5.0
TOLERANCIA_PERCENTUAL = 0.005
# Medição repetida: o dia seguinte tem que desfazer pelo menos 90% da diferença.
RESTO_MEDICAO_REPETIDA = 0.10
# Medição fora da linha: diferença mínima do dia para olhar o par.
DIFERENCA_MINIMA_MEDICAO_FORA = 500.0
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
                       WHEN POSITION('PODIUM' IN txt) > 0 THEN 'C6'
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
               m.quantidade_medida AS medida, m2.quantidade_medida AS medida_2_dias_antes,
               COALESCE(v.webpostos, 0) AS webpostos,
               m.quantidade_medida - (ma.quantidade_medida + COALESCE(d.total, 0)
                                      - COALESCE(v.total, 0)) AS perda_sobra
        FROM medicoes m
        JOIN medicoes ma
          ON ma.cod_empresa = m.cod_empresa AND ma.cod_filial = m.cod_filial
         AND ma.cod_produto = m.cod_produto AND ma.data_medicao = m.data_medicao - 1
        LEFT JOIN medicoes m2
          ON m2.cod_empresa = m.cod_empresa AND m2.cod_filial = m.cod_filial
         AND m2.cod_produto = m.cod_produto AND m2.data_medicao = m.data_medicao - 2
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
        litros, texto = _litros_a_mover(a, b), None
        if litros is not None:
            dia_a, dia_b = (x["dia"] - timedelta(days=1) for x in (a, b))
            texto = (
                f"Venda compensada: o WebPostos lançou {_br(a['webpostos'])} L em {dia_a:%d/%m} "
                f"e {_br(b['webpostos'])} L em {dia_b:%d/%m}; o posto informou "
                f"{_br(a['posto'])} L e {_br(b['posto'])} L."
            )
        elif _medicao_repetida(a, b):
            litros = -float(a["perda_sobra"])
            texto = (
                f"Medição compensada: a de {a['dia']:%d/%m} ({_br(a['medida'])} L) repete a de "
                f"{a['dia'] - timedelta(days=2):%d/%m}. Sem compensar: {_br(a['perda_sobra'])} L em "
                f"{a['dia']:%d/%m} e {_br(b['perda_sobra'])} L em {b['dia']:%d/%m}."
            )
        elif _medicao_fora_da_linha(a, b):
            litros = -float(a["perda_sobra"])
            texto = (
                f"Medição compensada: a de {a['dia']:%d/%m} ({_br(a['medida'])} L) está fora da linha "
                f"e o dia seguinte desfaz a diferença. Sem compensar: {_br(a['perda_sobra'])} L em "
                f"{a['dia']:%d/%m} e {_br(b['perda_sobra'])} L em {b['dia']:%d/%m}."
            )
        if texto is None:
            i += 1
            continue
        for linha, delta in ((a, litros), (b, -litros)):
            if data_ini <= linha["dia"] <= data_fim:
                chave = (linha["cod_filial"], linha["cod_produto"], linha["dia"])
                ajustes[chave] = {"litros": delta, "texto": texto}
        i += 2  # um dia entra num par só
    return ajustes


def _dias_seguidos(a, b):
    return (
        (a["cod_filial"], a["cod_produto"]) == (b["cod_filial"], b["cod_produto"])
        and b["dia"] - a["dia"] == timedelta(days=1)
    )


def _medicao_repetida(a, b):
    """A medição de `a` é cópia da de dois dias antes e `b` desfaz a diferença?"""
    if not _dias_seguidos(a, b) or a["medida_2_dias_antes"] != a["medida"]:
        return False
    ps_a, ps_b = float(a["perda_sobra"]), float(b["perda_sobra"])
    return abs(ps_a) > DIFERENCA_MINIMA and abs(ps_a + ps_b) <= RESTO_MEDICAO_REPETIDA * abs(ps_a)


def _medicao_fora_da_linha(a, b):
    """Diferença grande em `a` que `b` desfaz (medição de `a` digitada errada)?"""
    if not _dias_seguidos(a, b):
        return False
    ps_a, ps_b = float(a["perda_sobra"]), float(b["perda_sobra"])
    return (
        abs(ps_a) > DIFERENCA_MINIMA_MEDICAO_FORA
        and abs(ps_a + ps_b) <= RESTO_MEDICAO_REPETIDA * abs(ps_a)
    )


def _litros_a_mover(a, b):
    """Litros que saem do segundo dia para o primeiro, ou None se não é o caso."""
    if not _dias_seguidos(a, b):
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
