"""Auditar Descarregos: o que o gerente informou na medição × o que Operações
lançou em Informar Descarregos, por posto × produto × dia. Só leitura.

- Gerente: medicoes.quantidade_descarregada. A medição da manhã traz o
  descarrego da véspera, então data do descarrego = data_medicao - 1. Usa-se
  esta coluna, e não medicoes_descarregos, porque ela é a soma daquela e
  existe também antes de 27/11/2026, quando a janela foi criada.
- Operações: descarregos_combustiveis. Descarrego para venda extra conta no
  posto da venda, como em Perdas e Sobras; para coligada fica de fora (não
  entrou em posto nosso).

A comparação é pelo total do dia, e não compra a compra: com dois pedidos do
mesmo produto, o gerente às vezes escolhe o outro, e o total continua certo.
"""

from datetime import timedelta

TOLERANCIA = 0.005            # litros: abaixo disso é arredondamento
DIFERENCA_COM_EXPLICACAO = 0.1  # acima de 10% procura a compra em outro dia/posto


def _litros(v):
    s = f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return s[:-3] if s.endswith(",00") else s


def comparar_descarregos(cur, cod_empresa, filiais, de, ate, visiveis=None):
    """Uma linha por posto × produto × dia com descarrego de um dos lados.
    diferenca = gerente − Operações. cur precisa ser RealDictCursor.
    visiveis: filiais que o usuário acessa; nas notas, as demais saem sem nome
    (None = todas)."""
    if not filiais or de > ate:
        return []

    cur.execute("""
        WITH ger AS (
            SELECT cod_filial, btrim(cod_produto) AS cod_produto,
                   data_medicao - 1 AS data, SUM(quantidade_descarregada) AS q
              FROM medicoes
             WHERE cod_empresa = %(emp)s AND cod_filial = ANY(%(fil)s)
               AND data_medicao BETWEEN %(de)s::date + 1 AND %(ate)s::date + 1
               AND quantidade_descarregada <> 0
             GROUP BY 1, 2, 3
        ), ope AS (
            SELECT COALESCE(d.cod_filial_descarga, ve.cod_filial) AS cod_filial,
                   btrim(d.cod_produto) AS cod_produto,
                   d.data_descarrego AS data, SUM(d.quantidade_descarregada) AS q
              FROM descarregos_combustiveis d
              LEFT JOIN vendas_diarias ve ON ve.id = d.id_venda_extra
             WHERE d.cod_empresa = %(emp)s
               AND COALESCE(d.cod_filial_descarga, ve.cod_filial) = ANY(%(fil)s)
               AND d.data_descarrego BETWEEN %(de)s AND %(ate)s
             GROUP BY 1, 2, 3
        ), junto AS (
            SELECT cod_filial, cod_produto, data, ger.q AS gerente, ope.q AS operacoes
              FROM ger FULL JOIN ope USING (cod_filial, cod_produto, data)
        )
        SELECT j.*, f.nome_filial, COALESCE(c.descricao, j.cod_produto) AS produto
          FROM junto j
          LEFT JOIN filiais f ON f.cod_empresa = %(emp)s AND f.cod_filial = j.cod_filial
          LEFT JOIN combustiveis c ON c.cod_empresa = %(emp)s AND btrim(c.cod_produto) = j.cod_produto
         ORDER BY j.cod_filial, j.data, j.cod_produto
    """, {"emp": cod_empresa, "fil": list(filiais), "de": de, "ate": ate})

    linhas = []
    for r in cur.fetchall():
        g = float(r["gerente"]) if r["gerente"] is not None else None
        o = float(r["operacoes"]) if r["operacoes"] is not None else None
        dif = round((g or 0) - (o or 0), 2)
        if o is None:
            situacao = "SEM_OPERACOES"
        elif g is None:
            situacao = "SEM_GERENTE"
        elif abs(dif) > TOLERANCIA:
            situacao = "DIFERENCA"
        else:
            situacao = "IGUAL"
        linhas.append({
            "cod_filial": int(r["cod_filial"]), "nome_filial": r["nome_filial"] or "",
            "cod_produto": r["cod_produto"], "produto": r["produto"], "data": r["data"],
            "gerente": g, "operacoes": o, "diferenca": dif, "situacao": situacao,
            "notas": [],
        })
    _explicar(cur, cod_empresa, linhas, de, ate, visiveis)
    return linhas


def _explicar(cur, cod_empresa, linhas, de, ate, visiveis=None):
    """Nas diferenças grandes, diz onde o outro lado lançou a mesma compra:
    em outro dia, em outro posto ou numa coligada."""
    alvo = {
        (l["cod_filial"], l["cod_produto"], l["data"]): l for l in linhas
        if l["situacao"] in ("SEM_OPERACOES", "SEM_GERENTE")
        or (l["situacao"] == "DIFERENCA"
            and abs(l["diferenca"]) > DIFERENCA_COM_EXPLICACAO * (l["operacoes"] or 0))
    }
    if not alvo:
        return

    cur.execute("""
        WITH g AS (
            SELECT id_compra, cod_filial, btrim(cod_produto) AS cod_produto,
                   data_descarrego AS data, SUM(quantidade_descarregada) AS q
              FROM medicoes_descarregos
             WHERE cod_empresa = %(emp)s AND id_compra IS NOT NULL
               AND data_descarrego BETWEEN %(ini)s AND %(fim)s
             GROUP BY 1, 2, 3, 4
        ), o AS (
            SELECT d.id_compra, COALESCE(d.cod_filial_descarga, ve.cod_filial) AS cod_filial,
                   d.id_coligada, btrim(d.cod_produto) AS cod_produto,
                   d.data_descarrego AS data, SUM(d.quantidade_descarregada) AS q
              FROM descarregos_combustiveis d
              LEFT JOIN vendas_diarias ve ON ve.id = d.id_venda_extra
             WHERE d.cod_empresa = %(emp)s
               AND d.data_descarrego BETWEEN %(ini)s AND %(fim)s
             GROUP BY 1, 2, 3, 4, 5
        )
        SELECT id_compra,
               g.cod_filial AS g_filial, g.cod_produto AS g_produto, g.data AS g_data, g.q AS g_q,
               o.cod_filial AS o_filial, o.cod_produto AS o_produto, o.data AS o_data, o.q AS o_q,
               COALESCE(fo.nome_filial, co.nome) AS o_nome, fg.nome_filial AS g_nome
          FROM g JOIN o USING (id_compra)
          LEFT JOIN filiais fo ON fo.cod_empresa = %(emp)s AND fo.cod_filial = o.cod_filial
          LEFT JOIN filiais fg ON fg.cod_empresa = %(emp)s AND fg.cod_filial = g.cod_filial
          LEFT JOIN operacoes_coligadas co ON co.id_coligada = o.id_coligada
         WHERE (g.cod_filial, g.data) IS DISTINCT FROM (o.cod_filial, o.data)
         ORDER BY g.data, o.data
    """, {"emp": cod_empresa, "ini": de - timedelta(days=15), "fim": ate + timedelta(days=15)})

    def nome(cod, texto):
        if visiveis is not None and cod not in visiveis:
            return "outro destino"
        return texto or "outro destino"

    for r in cur.fetchall():
        l = alvo.get((r["g_filial"], r["g_produto"], r["g_data"]))
        if l and l["situacao"] != "SEM_GERENTE":
            l["notas"].append(
                f"Operações lançou {_litros(r['o_q'])} L da compra {r['id_compra']} "
                f"em {r['o_data']:%d/%m}, {nome(r['o_filial'], r['o_nome'])}")
        l = alvo.get((r["o_filial"], r["o_produto"], r["o_data"]))
        if l and l["situacao"] != "SEM_OPERACOES":
            l["notas"].append(
                f"Gerente informou {_litros(r['g_q'])} L da compra {r['id_compra']} "
                f"em {r['g_data']:%d/%m}, {nome(r['g_filial'], r['g_nome'])}")


def somar(linhas):
    t = {"qtd": 0, "gerente": 0.0, "operacoes": 0.0, "diferenca": 0.0,
         "qtd_dif": 0, "a_mais": 0.0, "a_menos": 0.0,
         "qtd_sem_operacoes": 0, "sem_operacoes": 0.0,
         "qtd_sem_gerente": 0, "sem_gerente": 0.0}
    for l in linhas:
        t["qtd"] += 1
        t["gerente"] += l["gerente"] or 0
        t["operacoes"] += l["operacoes"] or 0
        t["diferenca"] += l["diferenca"]
        if l["situacao"] == "DIFERENCA":
            t["qtd_dif"] += 1
            t["a_mais" if l["diferenca"] > 0 else "a_menos"] += l["diferenca"]
        elif l["situacao"] == "SEM_OPERACOES":
            t["qtd_sem_operacoes"] += 1
            t["sem_operacoes"] += l["diferenca"]
        elif l["situacao"] == "SEM_GERENTE":
            t["qtd_sem_gerente"] += 1
            t["sem_gerente"] += l["diferenca"]
    return t


def agrupar_por_filial(linhas):
    grupos = {}
    for l in linhas:
        g = grupos.setdefault(l["cod_filial"], {
            "cod_filial": l["cod_filial"], "nome_filial": l["nome_filial"], "linhas": []})
        g["linhas"].append(l)
    saida = []
    for cod in sorted(grupos):
        g = grupos[cod]
        g.update(somar(g["linhas"]))
        saida.append(g)
    return saida
