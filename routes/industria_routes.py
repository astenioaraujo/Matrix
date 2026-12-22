"""Módulo Indústria.

Resultado: o que a indústria faturou no mês contra o que saiu do caixa, no
total e por peça, só das filiais marcadas como Indústria (`filiais.industria`,
em Configurações → Filiais). Tudo calculado na consulta, nada gravado.
"""
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from flask import Blueprint, render_template, request, session, url_for
from psycopg2.extras import RealDictCursor

from db import get_connection
from routes.moda_routes import NOMES_TIPO, tipo_da_classificacao
from security_helpers import permissao_obrigatoria, usuario_tem_permissao

industria_bp = Blueprint("industria", __name__, url_prefix="/industria")

NOMES_MESES = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho",
               "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]

# Grupos gerenciais do fluxo de caixa que entram na conta, na ordem da tela.
GRUPOS_CUSTO = [(3, "Custo do produto"), (4, "Despesas"), (5, "Saídas não operacionais")]
GRUPO_DIVIDENDOS = 6
GRUPO_PRODUTO = 3
TIPO_SEM_CUSTO_PRODUTO = "FACCAO"   # o tecido é do cliente


def _pode(opcao):
    if session.get("tipo_global") == "superusuario":
        return True
    return usuario_tem_permissao(
        session["id_usuario"], str(session["cod_empresa"]).strip(), "INDUSTRIA", opcao)


def _fmt(valor, casas=2):
    if valor is None:
        return "—"
    return f"{valor:,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _resultado_por_tipo(venda, pecas, custos):
    """A mesma conta por tipo de venda (Private Label, Facção, Produto Próprio).

    Rateio experimental, sempre pela quantidade de peças: o custo do produto só
    entre os tipos que têm custo de produto (a facção não tem); despesas e
    saídas não operacionais entre todos. Aqui o por peça divide pelas peças do
    próprio tipo. Devolve None sem peças faturadas no período.
    """
    zero = Decimal(0)
    tipos = sorted((t for t in venda if pecas[t] > 0), key=lambda t: -venda[t])
    if not tipos:
        return None

    def ratear(valor, participantes):
        base = sum((pecas[t] for t in participantes), zero)
        return {t: valor * pecas[t] / base if t in participantes else zero for t in tipos}

    com_produto = [t for t in tipos if t != TIPO_SEM_CUSTO_PRODUTO]
    partes = [("Faturamento", {t: venda[t] for t in tipos})]
    partes += [(nome, ratear(custos[g], com_produto if g == GRUPO_PRODUTO else tipos))
               for g, nome in GRUPOS_CUSTO]
    partes.append(("Resultado", {t: sum((v[t] for _, v in partes), zero) for t in tipos}))

    qtds = [pecas[t] for t in tipos] + [sum((pecas[t] for t in tipos), zero)]
    return {
        "titulos": [NOMES_TIPO[t] for t in tipos],
        "pecas": qtds,
        # mês só de facção: o custo do produto não tem para onde ir
        "produto_sem_rateio": custos[GRUPO_PRODUTO] if not com_produto else zero,
        "linhas": [{"nome": nome,
                    "celulas": [{"valor": v, "por_peca": v / q if q else None}
                                for v, q in zip([valores[t] for t in tipos]
                                                + [sum(valores.values(), zero)], qtds)]}
                   for nome, valores in partes],
    }


def _nome_periodo(ano, meses):
    """'Novembro/2026', 'Jan a Nov/2026', 'Jan, Mar, Nov/2026' ou '2026'."""
    if len(meses) == 12:
        return str(ano)
    if len(meses) == 1:
        return f"{NOMES_MESES[meses[0] - 1]}/{ano}"
    curtos = [NOMES_MESES[m - 1][:3] for m in meses]
    if len(meses) > 2 and meses[-1] - meses[0] == len(meses) - 1:
        return f"{curtos[0]} a {curtos[-1]}/{ano}"
    return f"{', '.join(curtos)}/{ano}"


@industria_bp.route("/")
@permissao_obrigatoria("INDUSTRIA", "MENU")
def menu_industria():
    return render_template(
        "industria/menu.html",
        nome_empresa=session.get("nome_empresa", ""),
        pode={"RESULTADO": _pode("RESULTADO")},
        url_voltar=url_for("sistema.selecionar_sistema"),
    )


@industria_bp.route("/resultado")
@permissao_obrigatoria("INDUSTRIA", "RESULTADO", redirecionar_para="industria.menu_industria")
def resultado():
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = datetime.now(ZoneInfo("America/Recife")).date()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cod_filial::int AS cod_filial, nome_filial FROM filiais
            WHERE cod_empresa = %s AND industria ORDER BY 1
        """, (cod_empresa,))
        filiais = cur.fetchall()
        codigos = [f["cod_filial"] for f in filiais]

        cur.execute("""
            SELECT DISTINCT EXTRACT(YEAR FROM emissao)::int AS ano,
                            EXTRACT(MONTH FROM emissao)::int AS mes
            FROM moda_faturamento_itens
            WHERE cod_empresa = %s AND cod_filial = ANY(%s)
        """, (cod_empresa, codigos))
        com_faturamento = {(r["ano"], r["mes"]) for r in cur.fetchall()}
        cur.execute("""
            SELECT DISTINCT ano::int AS ano, mes::int AS mes FROM lancamentos
            WHERE cod_empresa = %s AND cod_filial = ANY(%s)
              AND ano IS NOT NULL AND mes IS NOT NULL
        """, (cod_empresa, codigos))
        com_caixa = {(r["ano"], r["mes"]) for r in cur.fetchall()}

        # `mes` repetido na URL = vários meses do ano somados num resultado só
        ano = request.args.get("ano", type=int)
        meses = sorted({m for m in request.args.getlist("mes", type=int) if 1 <= m <= 12})
        if not (ano and meses and 2000 <= ano <= 2100):
            # abre no último mês que tem os dois lados da conta
            ano, mes = max(com_faturamento & com_caixa, default=(hoje.year, hoje.month))
            meses = [mes]

        cur.execute("""
            SELECT cod_filial::int AS cod_filial, classificacao, SUM(quantidade) AS pecas,
                   SUM(valor_total) AS valor
            FROM moda_faturamento_itens
            WHERE cod_empresa = %s AND cod_filial = ANY(%s) AND emissao BETWEEN %s AND %s
              AND EXTRACT(MONTH FROM emissao)::int = ANY(%s)
            GROUP BY cod_filial, classificacao
        """, (cod_empresa, codigos, date(ano, 1, 1), date(ano, 12, 31), meses))
        faturamento = cur.fetchall()

        cur.execute("""
            SELECT cod_filial::int AS cod_filial, grupo, SUM(valor) AS valor FROM lancamentos
            WHERE cod_empresa = %s AND ano = %s AND mes = ANY(%s)
              AND cod_filial = ANY(%s)
            GROUP BY cod_filial, grupo
        """, (cod_empresa, ano, meses, codigos))
        caixa = {(r["cod_filial"], r["grupo"]): r["valor"] for r in cur.fetchall()}
    finally:
        cur.close()
        conn.close()

    # Mês com um lado só da conta distorce a soma; sem nenhum dos dois, não.
    nomes = lambda ms: ", ".join(NOMES_MESES[m - 1] for m in ms)
    falta_caixa = nomes(m for m in meses if (ano, m) in com_faturamento - com_caixa)
    falta_faturamento = nomes(m for m in meses if (ano, m) in com_caixa - com_faturamento)
    sem_dados = not any((ano, m) in com_faturamento | com_caixa for m in meses)

    # Setas: um mês anda mês a mês; vários, os mesmos meses no ano vizinho.
    if len(meses) == 1:
        m = meses[0]
        anterior = (ano, [m - 1]) if m > 1 else (ano - 1, [12])
        seguinte = (ano, [m + 1]) if m < 12 else (ano + 1, [1])
    else:
        anterior, seguinte = (ano - 1, meses), (ano + 1, meses)

    zero = Decimal(0)
    pecas = sum((f["pecas"] for f in faturamento), zero)
    venda_filial = dict.fromkeys(codigos, zero)
    venda_tipo, pecas_tipo = {}, {}
    for f in faturamento:
        venda_filial[f["cod_filial"]] += f["valor"]
        tipo = tipo_da_classificacao(f["classificacao"])
        venda_tipo[tipo] = venda_tipo.get(tipo, zero) + f["valor"]
        pecas_tipo[tipo] = pecas_tipo.get(tipo, zero) + f["pecas"]

    def linha(nome, por_filial):
        # Por peça divide sempre pelas peças da indústria inteira: a filial sem
        # faturamento (Utitextil) mostra quanto pesa em cada peça, e as colunas
        # das filiais somam o total.
        valores = [por_filial[c] for c in codigos] + [sum(por_filial.values(), zero)]
        return {"nome": nome,
                "celulas": [{"valor": v, "por_peca": v / pecas if pecas else None}
                            for v in valores]}

    # As saídas já vêm negativas do fluxo de caixa: o resultado é a soma.
    partes = [("Faturamento", venda_filial)]
    partes += [(nome, {c: caixa.get((c, g)) or zero for c in codigos})
               for g, nome in GRUPOS_CUSTO]
    partes.append(("Resultado", {c: sum((v[c] for _, v in partes), zero) for c in codigos}))

    por_tipo = _resultado_por_tipo(venda_tipo, pecas_tipo, {
        g: sum((caixa.get((c, g)) or zero for c in codigos), zero) for g, _ in GRUPOS_CUSTO})

    return render_template(
        "industria/resultado.html",
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano, meses=meses, periodo=_nome_periodo(ano, meses), nomes_meses=NOMES_MESES,
        anos=sorted({a for a, _ in com_faturamento | com_caixa} | {ano, hoje.year}),
        anterior=anterior, seguinte=seguinte,
        filiais=filiais,
        pecas=pecas,
        por_tipo=por_tipo,
        linhas=[linha(nome, valores) for nome, valores in partes],
        dividendos=sum((v for (_, g), v in caixa.items() if g == GRUPO_DIVIDENDOS), zero),
        falta_faturamento=falta_faturamento, falta_caixa=falta_caixa, sem_dados=sem_dados,
        fmt=_fmt,
        url_voltar=url_for("industria.menu_industria"),
    )
