"""Vendas → Moda (15/12/2026).

Faturamento da confecção (MUB, EMP015, TOTVS Moda). O relatório de
faturamento do TOTVS vem em CSV, uma linha por item de nota fiscal:

    CLIENTE;NOTA;Ds. Produto;QTD FAT.;VLR. UNIT.;TOTAL;EMISSAO;ENTREGA;CLASSIFICACAO

e termina numa linha de total (sem cliente, nota nem produto), que a
importação usa para conferir a soma — arquivo que não fecha é recusado.

Cada item vai para `moda_faturamento_itens` (o detalhe). Tudo o que a tela
mostra é somado na consulta. A venda se divide em três, tirados da
classificação (`tipo_da_classificacao`), nunca gravados:

    PRODUTO FACCAO   → Facção (serviço: a MUB costura a peça do cliente)
    PRIVATE LABEL    → Private Label (peça completa na marca do cliente)
    PRODUTO PROPRIO  → Produto Próprio (a marca própria, Colliman)

As rotas ficam no blueprint de Vendas (prefixo /vendas); este arquivo é
importado no fim de vendas_routes.py.
"""
import calendar
import csv
import io
import unicodedata
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation

from flask import render_template, session, redirect, url_for, request, flash
from psycopg2.extras import RealDictCursor

from db import get_connection, copiar_linhas
from security_helpers import permissao_obrigatoria, usuario_tem_permissao
from routes.sistema_routes import url_voltar_do_ramo
from routes.vendas_routes import (
    vendas_bp, formatar_numero_br, cor_excel_51, montar_grade_sintetica, montar_grade_mun,
    aplicar_heatmap_na_grade, aplicar_heatmap_na_coluna_total,
)

OPCOES_MODA = [
    "MENU_MODA",
    "CONSULTAR_MODA_FATURAMENTO",
    "IMPORTAR_MODA_FATURAMENTO",
]

MESES = ["", "Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho",
         "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]

# As três vendas, na ordem da tela. Classificação nova cai em OUTROS (que só
# aparece quando existe), para nada sumir calado.
TIPOS = [("FACCAO", "Facção"), ("PRIVATE_LABEL", "Private Label"),
         ("PRODUTO_PROPRIO", "Produto Próprio"), ("OUTROS", "Outros")]
NOMES_TIPO = dict(TIPOS)

COLUNAS_ARQUIVO = ["CLIENTE", "NOTA", "Ds. Produto", "QTD FAT.", "VLR. UNIT.",
                   "TOTAL", "EMISSAO", "ENTREGA", "CLASSIFICACAO"]

# Filial sugerida na importação: o arquivo "Faturamento MTZ" é da matriz.
FILIAL_PADRAO_IMPORTACAO = 1


def _cod_empresa():
    return str(session["cod_empresa"]).strip()


def _normalizar(texto):
    texto = unicodedata.normalize("NFKD", str(texto or ""))
    texto = "".join(c for c in texto if not unicodedata.combining(c))
    return " ".join(texto.upper().split())


def tipo_da_classificacao(classificacao):
    """PRODUTO FACCAO → FACCAO; PRIVATE LABEL → PRIVATE_LABEL;
    PRODUTO PROPRIO → PRODUTO_PROPRIO; outra → OUTROS."""
    c = _normalizar(classificacao)
    if "FACCAO" in c:
        return "FACCAO"
    if "PRIVATE" in c:
        return "PRIVATE_LABEL"
    if "PROPRIO" in c:
        return "PRODUTO_PROPRIO"
    return "OUTROS"


def _numero(texto, campo):
    """TOTVS grava no formato brasileiro: '98,5', '95,546667', '1.234,56'."""
    t = str(texto or "").strip()
    if not t:
        raise ValueError(f"{campo} em branco")
    t = t.replace(".", "").replace(",", ".")
    try:
        return Decimal(t)
    except InvalidOperation:
        raise ValueError(f"{campo} inválido: {texto!r}")


def _data(texto, campo, obrigatoria=True):
    t = str(texto or "").strip()
    if not t:
        if obrigatoria:
            raise ValueError(f"{campo} em branco")
        return None
    try:
        return datetime.strptime(t, "%d/%m/%Y").date()
    except ValueError:
        raise ValueError(f"{campo} inválida: {texto!r}")


def _pode(opcao):
    if str(session.get("tipo_global") or "").strip().lower() == "superusuario":
        return True
    return usuario_tem_permissao(session["id_usuario"], _cod_empresa(), "VENDAS", opcao)


def _permissoes():
    return {opcao: _pode(opcao) for opcao in OPCOES_MODA}


def _fmt(valor, casas=2):
    if valor is None:
        return ""
    return formatar_numero_br(valor, casas)


def nome_periodo(ano, meses):
    """'Novembro/2026', 'Jan a Nov/2026', 'Jan, Mar, Nov/2026' ou '2026'."""
    if len(meses) == 12:
        return str(ano)
    if len(meses) == 1:
        return f"{MESES[meses[0]]}/{ano}"
    curtos = [MESES[m][:3] for m in meses]
    if len(meses) > 2 and meses[-1] - meses[0] == len(meses) - 1:
        return f"{curtos[0]} a {curtos[-1]}/{ano}"
    return f"{', '.join(curtos)}/{ano}"


def _filiais(cur, cod_empresa):
    cur.execute("""
        SELECT cod_filial, nome_filial FROM filiais
        WHERE cod_empresa = %s ORDER BY cod_filial
    """, (cod_empresa,))
    return [{"cod_filial": int(r["cod_filial"]), "nome_filial": r["nome_filial"]}
            for r in cur.fetchall()]


# =========================
# MENU
# =========================
@vendas_bp.route("/moda")
def menu_moda():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode = _permissoes()
    if not any(pode.values()):
        flash("Você não tem permissão para acessar Moda.", "error")
        return redirect(url_for("sistema.menu_vendas"))

    return render_template(
        "moda/menu.html",
        nome_empresa=session.get("nome_empresa"),
        pode=pode,
        url_voltar=url_voltar_do_ramo(),
    )


# =========================
# IMPORTAÇÃO
# =========================
def ler_csv_faturamento(conteudo):
    """Lê o CSV de faturamento do TOTVS. Devolve (itens, total_arquivo, erros).

    `total_arquivo` é a linha de total do relatório (quantidade, valor), ou
    None se o arquivo não a trouxer.
    """
    for codificacao in ("utf-8-sig", "latin-1"):
        try:
            texto = conteudo.decode(codificacao)
            break
        except UnicodeDecodeError:
            continue

    leitor = csv.DictReader(io.StringIO(texto), delimiter=";")
    cabecalho = [c.strip() for c in (leitor.fieldnames or [])]
    faltando = [c for c in COLUNAS_ARQUIVO if c not in cabecalho]
    if faltando:
        raise ValueError(
            "O arquivo não parece ser o relatório de faturamento do TOTVS "
            f"(faltam as colunas {', '.join(faltando)})."
        )

    itens, erros, total_arquivo = [], [], None
    for numero, bruto in enumerate(leitor, start=2):
        bruto = {(k or "").strip(): (v or "").strip() for k, v in bruto.items()}
        if not any(bruto.values()):
            continue
        # Linha de total do relatório: sem nota e sem produto.
        if not bruto["NOTA"] and not bruto["Ds. Produto"]:
            try:
                total_arquivo = (_numero(bruto["QTD FAT."], "quantidade"),
                                 _numero(bruto["TOTAL"], "total"))
            except ValueError as e:
                erros.append(f"Linha {numero} (total do relatório): {e}")
            continue
        try:
            if not bruto["NOTA"]:
                raise ValueError("item sem número de nota")
            itens.append({
                "linha_arquivo": numero,
                "nota": bruto["NOTA"],
                "cliente": " ".join(bruto["CLIENTE"].split()),
                "produto": bruto["Ds. Produto"],
                "quantidade": _numero(bruto["QTD FAT."], "quantidade"),
                "valor_unitario": _numero(bruto["VLR. UNIT."], "valor unitário"),
                "valor_total": _numero(bruto["TOTAL"], "total"),
                "emissao": _data(bruto["EMISSAO"], "emissão"),
                "entrega": _data(bruto["ENTREGA"], "entrega", obrigatoria=False),
                "classificacao": " ".join(bruto["CLASSIFICACAO"].split()),
            })
        except ValueError as e:
            erros.append(f"Linha {numero}: {e}")

    return itens, total_arquivo, erros


def _meses_do_arquivo(itens):
    return sorted({(i["emissao"].year, i["emissao"].month) for i in itens})


def gravar_faturamento(cur, cod_empresa, cod_filial, itens, nome_arquivo):
    """Substitui, na filial, os meses que o arquivo cobre.

    O relatório é mensal: reimportar o mês (corrigido ou mais completo) troca
    o mês inteiro, e nota cancelada depois some junto. Devolve quantos itens
    saíram.
    """
    apagados = 0
    for ano, mes in _meses_do_arquivo(itens):
        cur.execute("""
            DELETE FROM moda_faturamento_itens
             WHERE cod_empresa = %s AND cod_filial = %s
               AND emissao BETWEEN %s AND %s
        """, (cod_empresa, cod_filial, date(ano, mes, 1),
              date(ano, mes, calendar.monthrange(ano, mes)[1])))
        apagados += cur.rowcount

    colunas = ["cod_empresa", "cod_filial", "nota", "cliente", "produto", "quantidade",
               "valor_unitario", "valor_total", "emissao", "entrega", "classificacao",
               "linha_arquivo", "arquivo"]
    linhas = [tuple(dict(i, cod_empresa=cod_empresa, cod_filial=cod_filial,
                         arquivo=nome_arquivo)[c] for c in colunas) for i in itens]
    copiar_linhas(cur, "moda_faturamento_itens", colunas, linhas)
    return apagados


@vendas_bp.route("/moda/faturamento/importar", methods=["GET", "POST"])
@permissao_obrigatoria("VENDAS", "IMPORTAR_MODA_FATURAMENTO", redirecionar_para="vendas.menu_moda")
def moda_faturamento_importar():
    cod_empresa = _cod_empresa()
    resultado, erro = None, None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais = _filiais(cur, cod_empresa)
        codigos = {f["cod_filial"] for f in filiais}
        filial = request.form.get("filial", type=int) or (
            FILIAL_PADRAO_IMPORTACAO if FILIAL_PADRAO_IMPORTACAO in codigos
            else (filiais[0]["cod_filial"] if filiais else None))

        if request.method == "POST":
            arquivo = request.files.get("arquivo")
            try:
                if filial not in codigos:
                    raise ValueError("Escolha a filial do faturamento.")
                if not arquivo or not arquivo.filename:
                    raise ValueError("Escolha o arquivo de faturamento (.csv) exportado do TOTVS.")

                itens, total_arquivo, erros = ler_csv_faturamento(arquivo.read())
                if erros:
                    # Item recusado faria o mês ficar menor que a nota: nada é gravado.
                    raise ValueError("O arquivo tem linhas que não deu para ler — nada foi gravado:\n"
                                     + "\n".join(erros[:20]))
                if not itens:
                    raise ValueError("Nenhum item de nota encontrado no arquivo.")

                qtd = sum(i["quantidade"] for i in itens)
                valor = sum(i["valor_total"] for i in itens)
                if total_arquivo and (qtd != total_arquivo[0]
                                      or abs(valor - total_arquivo[1]) > Decimal("0.01")):
                    raise ValueError(
                        f"A soma dos itens ({_fmt(qtd, 0)} peças, R$ {_fmt(valor)}) não fecha com o "
                        f"total do relatório ({_fmt(total_arquivo[0], 0)} peças, "
                        f"R$ {_fmt(total_arquivo[1])}) — nada foi gravado."
                    )

                apagados = gravar_faturamento(cur, cod_empresa, filial, itens, arquivo.filename)
                conn.commit()

                por_classe = defaultdict(lambda: {"itens": 0, "notas": set(),
                                                  "pecas": Decimal(0), "valor": Decimal(0)})
                for i in itens:
                    c = por_classe[(tipo_da_classificacao(i["classificacao"]), i["classificacao"])]
                    c["itens"] += 1
                    c["notas"].add(i["nota"])
                    c["pecas"] += i["quantidade"]
                    c["valor"] += i["valor_total"]

                resultado = {
                    "itens": len(itens),
                    "notas": len({i["nota"] for i in itens}),
                    "pecas": qtd,
                    "valor": valor,
                    "conferido": total_arquivo is not None,
                    "apagados": apagados,
                    "meses": [f"{MESES[m]}/{a}" for a, m in _meses_do_arquivo(itens)],
                    "data_min": min(i["emissao"] for i in itens),
                    "data_max": max(i["emissao"] for i in itens),
                    "filial": next(f["nome_filial"] for f in filiais if f["cod_filial"] == filial),
                    "classes": [
                        {"tipo": NOMES_TIPO[t], "classificacao": c or "(sem classificação)",
                         "itens": v["itens"], "notas": len(v["notas"]),
                         "pecas": v["pecas"], "valor": v["valor"]}
                        for (t, c), v in sorted(por_classe.items(),
                                                key=lambda kv: ([k for k, _ in TIPOS].index(kv[0][0]),
                                                                -kv[1]["valor"]))
                    ],
                    "ano": max(i["emissao"] for i in itens).year,
                    "mes": max(i["emissao"] for i in itens).month,
                    "cod_filial": filial,
                }
            except ValueError as e:
                conn.rollback()
                erro = str(e)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "moda/importar.html",
        nome_empresa=session.get("nome_empresa"),
        filiais=filiais,
        filial=filial,
        resultado=resultado,
        erro=erro,
        fmt=_fmt,
        pode_consultar=_pode("CONSULTAR_MODA_FATURAMENTO"),
        url_voltar=url_for("vendas.menu_moda"),
    )


# =========================
# CONSULTAR FATURAMENTO
# =========================
def _meses_com_faturamento(cur, cod_empresa, filiais):
    cur.execute(f"""
        SELECT DISTINCT EXTRACT(YEAR FROM emissao)::int AS ano,
                        EXTRACT(MONTH FROM emissao)::int AS mes
        FROM moda_faturamento_itens
        WHERE cod_empresa = %s {"AND cod_filial = ANY(%s)" if filiais else ""}
        ORDER BY 1, 2
    """, (cod_empresa, filiais) if filiais else (cod_empresa,))
    return [(r["ano"], r["mes"]) for r in cur.fetchall()]


def _novo_acumulador():
    return {"notas": set(), "itens": 0, "pecas": Decimal(0), "valor": Decimal(0)}


def _somar(acc, item):
    acc["notas"].add((item["cod_filial"], item["nota"]))
    acc["itens"] += 1
    acc["pecas"] += item["quantidade"]
    acc["valor"] += item["valor_total"]


def _fechar(acc, total_valor):
    """Acumulador → linha da tela (preço médio e % calculados aqui)."""
    return {
        "notas": len(acc["notas"]),
        "itens": acc["itens"],
        "pecas": acc["pecas"],
        "valor": acc["valor"],
        "preco_medio": (acc["valor"] / acc["pecas"]) if acc["pecas"] else None,
        "pct": (acc["valor"] / total_valor * 100) if total_valor else None,
    }


@vendas_bp.route("/moda/faturamento")
@permissao_obrigatoria("VENDAS", "CONSULTAR_MODA_FATURAMENTO", redirecionar_para="vendas.menu_moda")
def moda_faturamento():
    cod_empresa = _cod_empresa()
    # `filial` repetido na URL = várias filiais; nenhuma = todas.
    filiais_pedidas = set(request.args.getlist("filial", type=int))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais_todas = _filiais(cur, cod_empresa)
        cur.execute("""
            SELECT DISTINCT cod_filial FROM moda_faturamento_itens WHERE cod_empresa = %s
        """, (cod_empresa,))
        com_dados = {int(r["cod_filial"]) for r in cur.fetchall()}
        filiais = [f for f in filiais_todas if f["cod_filial"] in com_dados]
        filiais_sel = sorted(filiais_pedidas & com_dados)

        com_faturamento = _meses_com_faturamento(cur, cod_empresa, filiais_sel)
        # `mes` repetido na URL = vários meses do ano somados
        ano = request.args.get("ano", type=int)
        meses = sorted({m for m in request.args.getlist("mes", type=int) if 1 <= m <= 12})
        if not (ano and meses and 2000 <= ano <= 2100):
            ano, mes = com_faturamento[-1] if com_faturamento else (date.today().year, date.today().month)
            meses = [mes]
        # Setas: um mês pula para o vizinho com faturamento; vários, os mesmos
        # meses do ano vizinho, se houver faturamento neles.
        if len(meses) == 1:
            antes = [(a, [m]) for a, m in com_faturamento if (a, m) < (ano, meses[0])]
            depois = [(a, [m]) for a, m in com_faturamento if (a, m) > (ano, meses[0])]
        else:
            tem = lambda a: any((a, m) in com_faturamento for m in meses)
            antes = [(ano - 1, meses)] if tem(ano - 1) else []
            depois = [(ano + 1, meses)] if tem(ano + 1) else []
        anos = sorted({a for a, _ in _meses_com_faturamento(cur, cod_empresa, [])}
                      | {ano, date.today().year})

        cur.execute(f"""
            SELECT cod_filial, nota, cliente, produto, quantidade, valor_unitario,
                   valor_total, emissao, classificacao
            FROM moda_faturamento_itens
            WHERE cod_empresa = %s
              AND emissao BETWEEN %s AND %s
              AND EXTRACT(MONTH FROM emissao)::int = ANY(%s)
              {"AND cod_filial = ANY(%s)" if filiais_sel else ""}
            ORDER BY emissao, nota, linha_arquivo
        """, (cod_empresa, date(ano, 1, 1), date(ano, 12, 31), meses)
             + ((filiais_sel,) if filiais_sel else ()))
        itens = cur.fetchall()

        # Nome do quadro-resumo: o nome fantasia, como no quadro de combustíveis.
        cur.execute("SELECT nome_fantasia FROM empresas WHERE cod_empresa = %s", (cod_empresa,))
        nome_curto = (cur.fetchone() or {}).get("nome_fantasia") or session.get("nome_empresa")

        # Quando o faturamento foi importado (criado_em é UTC; Recife = UTC−3).
        cur.execute("SELECT MAX(criado_em) AS ultima FROM moda_faturamento_itens WHERE cod_empresa = %s",
                    (cod_empresa,))
        ultima = (cur.fetchone() or {}).get("ultima")
        importado_em = (ultima - timedelta(hours=3)).strftime("%d/%m/%y %H:%M") if ultima else None
    finally:
        cur.close()
        conn.close()

    total = _novo_acumulador()
    por_tipo = defaultdict(_novo_acumulador)
    por_classe = defaultdict(_novo_acumulador)
    por_cliente = defaultdict(lambda: {"total": _novo_acumulador(),
                                       **{t: _novo_acumulador() for t, _ in TIPOS}})
    por_dia = defaultdict(lambda: {"total": _novo_acumulador(),
                                   **{t: _novo_acumulador() for t, _ in TIPOS}})
    notas = {}
    for i in itens:
        tipo = tipo_da_classificacao(i["classificacao"])
        _somar(total, i)
        _somar(por_tipo[tipo], i)
        _somar(por_classe[(tipo, i["classificacao"])], i)
        cliente = i["cliente"] or "(sem cliente)"
        _somar(por_cliente[cliente]["total"], i)
        _somar(por_cliente[cliente][tipo], i)
        _somar(por_dia[i["emissao"]]["total"], i)
        _somar(por_dia[i["emissao"]][tipo], i)
        chave = (i["cod_filial"], i["nota"])
        n = notas.setdefault(chave, {"nota": i["nota"], "cod_filial": i["cod_filial"],
                                     "emissao": i["emissao"], "cliente": cliente,
                                     "classificacoes": set(), "tipo": tipo,
                                     "pecas": Decimal(0), "valor": Decimal(0), "itens": []})
        n["classificacoes"].add(i["classificacao"])
        n["pecas"] += i["quantidade"]
        n["valor"] += i["valor_total"]
        n["itens"].append(i)

    valor_total = total["valor"]
    blocos_tipo = []
    for t, nome in TIPOS:
        if t not in por_tipo:
            continue
        classes = sorted(((c, _fechar(v, valor_total)) for (tt, c), v in por_classe.items() if tt == t),
                         key=lambda cv: -cv[1]["valor"])
        blocos_tipo.append({"tipo": t, "nome": nome, "total": _fechar(por_tipo[t], valor_total),
                            "classes": [dict(v, nome=c or "(sem classificação)") for c, v in classes]})

    # Do maior faturamento para o menor (no quadro e nas colunas por tipo).
    blocos_tipo.sort(key=lambda b: -b["total"]["valor"])
    tipos = [(b["tipo"], b["nome"]) for b in blocos_tipo]

    # Quadro-resumo no desenho do de combustíveis: uma linha por venda.
    hoje = date.today()
    resumo = {
        "periodo": f"{MESES[meses[0]][:3]}/{str(ano)[2:]}" if len(meses) == 1 else nome_periodo(ano, meses),
        "parcial": ano == hoje.year and hoje.month in meses,
        "linhas": [{"nome": b["nome"], "pecas": b["total"]["pecas"], "valor": b["total"]["valor"]}
                   for b in blocos_tipo],
        "pecas": total["pecas"],
        "valor": total["valor"],
    }

    clientes = sorted(
        ({"nome": nome, "total": _fechar(v["total"], valor_total),
          **{t: v[t]["valor"] for t, _ in TIPOS}} for nome, v in por_cliente.items()),
        key=lambda c: -c["total"]["valor"])
    if clientes:
        mn = min(c["total"]["valor"] for c in clientes)
        mx = max(c["total"]["valor"] for c in clientes)
        for c in clientes:
            c["cor"] = cor_excel_51(c["total"]["valor"], mn, mx)

    dias = [{"data": d, "total": _fechar(v["total"], valor_total),
             **{t: v[t]["valor"] for t, _ in TIPOS}} for d, v in sorted(por_dia.items())]
    if dias:
        mn = min(d["total"]["valor"] for d in dias)
        mx = max(d["total"]["valor"] for d in dias)
        for d in dias:
            d["cor"] = cor_excel_51(d["total"]["valor"], mn, mx)

    lista_notas = sorted(notas.values(), key=lambda n: (n["emissao"], n["nota"]))
    for n in lista_notas:
        n["classificacoes"] = ", ".join(sorted(c or "(sem classificação)" for c in n["classificacoes"]))

    nomes_filiais = {f["cod_filial"]: f["nome_filial"] for f in filiais_todas}
    return render_template(
        "moda/faturamento.html",
        nome_empresa=session.get("nome_empresa"),
        ano=ano, meses=meses, periodo=nome_periodo(ano, meses), nomes_meses=MESES[1:],
        anterior=antes[-1] if antes else None,
        seguinte=depois[0] if depois else None,
        anos=anos,
        filiais=filiais, filiais_sel=filiais_sel, nomes_filiais=nomes_filiais,
        tipos=tipos,
        resumo=resumo,
        importado_em=importado_em,
        nome_curto=nome_curto,
        total=_fechar(total, valor_total),
        blocos_tipo=blocos_tipo,
        clientes=clientes,
        dias=dias,
        notas=lista_notas,
        fmt=_fmt,
        pode_importar=_pode("IMPORTAR_MODA_FATURAMENTO"),
        url_voltar=url_for("vendas.menu_moda"),
    )


# =========================
# FATURAMENTO ANUAL
# =========================
@vendas_bp.route("/moda/faturamento/anual")
@permissao_obrigatoria("VENDAS", "CONSULTAR_MODA_FATURAMENTO", redirecionar_para="vendas.menu_moda")
def moda_faturamento_anual():
    """Matrizes mês × filial do ano (valor, preço médio e peças), com as mesmas
    grades e o mesmo mapa de calor das Vendas Sintéticas dos postos."""
    cod_empresa = _cod_empresa()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        anos = sorted({a for a, _ in _meses_com_faturamento(cur, cod_empresa, [])})
        ano = request.args.get("ano", type=int)
        if not ano or not 2000 <= ano <= 2100:
            ano = anos[-1] if anos else date.today().year

        cur.execute("""
            SELECT cod_filial, EXTRACT(YEAR FROM emissao)::int AS ano,
                   EXTRACT(MONTH FROM emissao)::int AS mes,
                   SUM(valor_total) AS valor, SUM(quantidade) AS pecas
            FROM moda_faturamento_itens
            WHERE cod_empresa = %s AND emissao BETWEEN %s AND %s
            GROUP BY 1, 2, 3
        """, (cod_empresa, date(ano, 1, 1), date(ano, 12, 31)))
        registros = cur.fetchall()
        com_venda = {int(r["cod_filial"]) for r in registros}
        filiais = [f for f in _filiais(cur, cod_empresa) if f["cod_filial"] in com_venda]
    finally:
        cur.close()
        conn.close()

    hoje = date.today()
    meses = sorted({r["mes"] for r in registros})
    mes_parcial = hoje.month if ano == hoje.year and hoje.month in meses else None
    fechados = [r for r in registros if r["mes"] != mes_parcial]

    def grade(campo):
        g = montar_grade_sintetica(filiais, registros, campo)
        # O mês em andamento aparece e soma no TOTAL, mas puxaria a média para
        # baixo: MED e PROJ saem só dos meses fechados.
        base = montar_grade_sintetica(filiais, fechados, campo)
        g["linha_med_12m"], g["linha_proj_12m"] = base["linha_med_12m"], base["linha_proj_12m"]
        return g

    grade_valores, grade_pecas = grade("valor"), grade("pecas")
    # A conta da MUN dos postos (MB ÷ quantidade) com o valor no lugar da MB.
    grade_preco = montar_grade_mun(filiais, grade_valores, grade_pecas)
    for g in (grade_valores, grade_preco, grade_pecas):
        aplicar_heatmap_na_grade(g)
        aplicar_heatmap_na_coluna_total(g)

    return render_template(
        "moda/faturamento_anual.html",
        nome_empresa=session.get("nome_empresa"),
        ano=ano, meses=meses, mes_parcial=mes_parcial,
        anterior=max((a for a in anos if a < ano), default=None),
        seguinte=min((a for a in anos if a > ano), default=None),
        filiais=filiais,
        grade_valores=grade_valores, grade_preco=grade_preco, grade_pecas=grade_pecas,
        fmt=_fmt,
        url_voltar=url_for("vendas.menu_moda"),
    )
