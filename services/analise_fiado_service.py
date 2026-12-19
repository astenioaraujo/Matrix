"""Análise do fiado (CR) mostrada em Importar Fiado.

Tudo é calculado na abertura da tela, a partir das importações já gravadas —
nada é persistido e não há IA: são regras fixas, com os limites abaixo.
Dívida subindo ou parada é má notícia (vermelho); dívida caindo é boa (verde),
com o lembrete de conferir se o recebimento entrou.
"""
import re
from collections import defaultdict
from datetime import timedelta

DIAS_RECENTES = 7               # variações bruscas procuradas nos últimos dias
DIAS_MES = 30                   # comparação mais longa
DIAS_SEM_IMPORTAR = 7

VAR_FILIAL_VALOR = 30000        # posto: as duas condições juntas
VAR_FILIAL_PCT = 0.15
VAR_CLIENTE_VALOR = 20000       # cliente, entre duas importações seguidas
VAR_CLIENTE_PCT = 0.50
CRESC_MES_VALOR = 50000         # cliente, em 30 dias
CRESC_MES_PCT = 0.40
PARADO_VALOR = 10000            # saldo idêntico há 30 dias ou mais
CONCENTRACAO_VALOR = 100000     # um cliente com metade do fiado do posto
CONCENTRACAO_PCT = 0.50
EQUIPE_VALOR = 5000

_RE_EQUIPE = re.compile(r"\b(FRENTISTA|GERENTE|FUNCION[AÁ]RI[OA])\b", re.I)


def _rs(valor):
    texto = f"{abs(valor):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"R$ {texto}"


def _pct(novo, antigo):
    if not antigo:
        return ""
    return f" ({(novo / antigo - 1) * 100:+.0f}%)".replace("-", "−")


def _nome_cliente(cliente):
    """Tira o código do WebPostos da frente: "001113 - MUNICIPIO..."."""
    return re.sub(r"^\s*\d+\s*-\s*", "", cliente or "").strip()


def _codigo_cliente(cliente):
    """O cliente é o código: o WebPostos muda a grafia do nome, e pelo nome a
    mudança viraria um cliente que zerou e outro que passou a dever."""
    return (cliente or "").split(" - ", 1)[0].strip()


def _brusca(antes, depois, valor_min, pct_min):
    dif = depois - antes
    return abs(dif) >= valor_min and (not antes or abs(dif) / antes >= pct_min)


def analisar_fiado(cur, cod_empresa, hoje):
    """Devolve {"destaques": [...], "resumo": [...], "grupos": [{titulo, itens}], "acompanhar": [...],
    "qtd_alertas": n, "qtd_boas": n} ou None quando a empresa não tem importação.
    `cur` é um RealDictCursor."""
    cur.execute("""
        SELECT id, data_referencia AS data, total_geral
        FROM fiado_importacoes WHERE cod_empresa = %s
        ORDER BY data_referencia
    """, (cod_empresa,))
    importacoes = cur.fetchall()
    if not importacoes:
        return None

    ultima = importacoes[-1]
    anterior = importacoes[-2] if len(importacoes) > 1 else None
    limite_mes = ultima["data"] - timedelta(days=DIAS_MES)
    antigas = [i for i in importacoes if i["data"] <= limite_mes]
    mes = antigas[-1] if antigas else None

    # pares de importações seguidas que terminam nos últimos dias
    inicio = ultima["data"] - timedelta(days=DIAS_RECENTES)
    pares = [(a, b) for a, b in zip(importacoes, importacoes[1:]) if b["data"] > inicio]

    ids = {ultima["id"]} | {i["id"] for par in pares for i in par}
    if mes:
        ids.add(mes["id"])
    ids = list(ids)

    cur.execute("""
        SELECT UPPER(nome_filial_importacao) AS nome_import, nome_filial
        FROM filiais
        WHERE cod_empresa = %s AND COALESCE(nome_filial_importacao, '') <> ''
    """, (cod_empresa,))
    nomes = {r["nome_import"]: r["nome_filial"] for r in cur.fetchall()}

    def posto(nome_import):
        return nomes.get(nome_import, nome_import)

    filiais = defaultdict(lambda: defaultdict(float))
    cur.execute("""
        SELECT id_importacao, UPPER(nome_filial_import) AS filial, saldo
        FROM fiado_filiais WHERE id_importacao = ANY(%s)
    """, (ids,))
    for r in cur.fetchall():
        filiais[r["id_importacao"]][r["filial"]] += float(r["saldo"] or 0)

    clientes = defaultdict(lambda: defaultdict(float))
    grafia = {}                 # (posto, código) → nome na importação mais recente
    cur.execute("""
        SELECT c.id_importacao, UPPER(c.nome_filial_import) AS filial, c.cliente, c.saldo
        FROM fiado_clientes c
        JOIN fiado_importacoes i ON i.id = c.id_importacao
        WHERE c.id_importacao = ANY(%s)
        ORDER BY i.data_referencia
    """, (ids,))
    for r in cur.fetchall():
        k = (r["filial"], _codigo_cliente(r["cliente"]))
        clientes[r["id_importacao"]][k] += float(r["saldo"] or 0)
        grafia[k] = r["cliente"]

    def nome(k):
        return _nome_cliente(grafia.get(k, k[1]))

    fil_hoje, cli_hoje = filiais[ultima["id"]], clientes[ultima["id"]]
    total = float(ultima["total_geral"] or 0)

    # ---------- visão geral ----------
    resumo = []                 # {"texto", "tom"}: tom "bom", "ruim" ou neutro

    def frase(texto, tom=""):
        resumo.append({"texto": texto, "tom": tom})

    for ref, rotulo in ((anterior, "importação anterior"),
                        (None if mes is anterior else mes, "cerca de 30 dias antes")):
        if not ref:
            continue
        base = float(ref["total_geral"] or 0)
        dif = total - base
        verbo = "subiu" if dif > 0 else "caiu" if dif < 0 else "não mudou"
        frase(
            f"O fiado {verbo}" + (f" {_rs(dif)}{_pct(total, base)}" if dif else "")
            + f" desde {ref['data']:%d/%m/%Y} ({rotulo}), quando era {_rs(base)}.",
            "ruim" if dif > 0 else "bom" if dif < 0 else "")

    if mes:
        fil_mes = filiais[mes["id"]]
        difs = sorted(((fil_hoje.get(f, 0) - fil_mes.get(f, 0), f)
                       for f in set(fil_hoje) | set(fil_mes)), reverse=True)

        def lista(itens):
            return "; ".join(
                f"{posto(f)} {'+' if d > 0 else '−'}{_rs(d)}{_pct(fil_hoje.get(f, 0), fil_mes.get(f, 0))}"
                for d, f in itens)
        altas = [x for x in difs if x[0] > 0][:3]
        quedas = [x for x in reversed(difs) if x[0] < 0][:3]
        if altas:
            frase(f"Postos que mais subiram desde {mes['data']:%d/%m}: {lista(altas)}.", "ruim")
        if quedas:
            frase(f"Postos que mais caíram desde {mes['data']:%d/%m}: {lista(quedas)}.", "bom")

    # o mesmo cliente deve em mais de um posto: soma pelo nome
    por_nome = defaultdict(float)
    for k, saldo in cli_hoje.items():
        por_nome[nome(k)] += saldo
    maiores = sorted(por_nome.items(), key=lambda x: -x[1])
    if total > 0 and maiores:
        top = maiores[:10]
        frase(
            f"Os {len(top)} maiores devedores somam {sum(v for _, v in top) / total * 100:.0f}% do fiado. "
            "Os três primeiros: " + "; ".join(f"{n} {_rs(v)}" for n, v in maiores[:3]) + ".")

    # ---------- o que mais pede atenção (abre o quadro) ----------
    destaques = []

    def destaque(titulo, texto, tom="ruim"):
        destaques.append({"titulo": titulo, "texto": texto, "tom": tom})

    # ---------- alertas ----------
    grupos = []
    ja_citados = set()          # cliente já explicado na variação do posto

    def grupo(titulo, itens):
        """itens: [(peso, texto)] ou [(peso, texto, bom)]. As más notícias vêm
        antes das boas e, em cada parte, o maior valor primeiro."""
        linhas = [{"peso": i[0], "texto": i[1], "bom": len(i) > 2 and i[2]} for i in itens]
        if linhas:
            linhas.sort(key=lambda x: (x["bom"], -x["peso"]))
            grupos.append({"titulo": titulo, "itens": linhas})

    importacao = []
    dias = (hoje - ultima["data"]).days
    if dias > DIAS_SEM_IMPORTAR:
        importacao.append((dias, f"O fiado não é importado há {dias} dias. A última posição é de "
                                 f"{ultima['data']:%d/%m/%Y}, e tudo aqui se refere a ela."))
    for f, saldo in fil_hoje.items():
        if f not in nomes and abs(saldo) >= 0.01:
            importacao.append((1, f"{f}: veio no arquivo com {_rs(saldo)} e não está ligado a nenhum "
                                  "posto do cadastro; fica fora das consultas por área."))
    grupo("Importação", importacao)
    if dias > DIAS_SEM_IMPORTAR:
        destaque("Importação atrasada", f"o fiado não é importado há {dias} dias.")
    sem_cadastro = sorted(f for f, v in fil_hoje.items() if f not in nomes and abs(v) >= 0.01)
    if sem_cadastro:
        destaque("Posto sem cadastro", f"{', '.join(sem_cadastro)} veio no arquivo e ficou sem área.")

    var_postos, var_clientes = [], []
    saltos = []                 # os mesmos alertas de posto, em dados, para o resumo
    for a, b in pares:
        fa, fb = filiais[a["id"]], filiais[b["id"]]
        ca, cb = clientes[a["id"]], clientes[b["id"]]
        periodo = f"de {a['data']:%d/%m} para {b['data']:%d/%m}"
        for f in set(fa) | set(fb):
            antes, depois = fa.get(f, 0.0), fb.get(f, 0.0)
            if not _brusca(antes, depois, VAR_FILIAL_VALOR, VAR_FILIAL_PCT):
                continue
            subiu = depois > antes
            texto = (f"{posto(f)} {'subiu' if subiu else 'caiu'} {_rs(depois - antes)}"
                     f"{_pct(depois, antes)} {periodo}: {_rs(antes)} → {_rs(depois)}.")
            salto = {"posto": f, "antes": antes, "depois": depois, "data": b["data"], "causa": ""}
            saltos.append(salto)
            difs = [(cb.get(k, 0) - ca.get(k, 0), k) for k in set(ca) | set(cb) if k[0] == f]
            if difs:
                d, k = (max if subiu else min)(difs)
                if abs(d) >= 0.3 * abs(depois - antes):
                    ja_citados.add((b["id"], k))
                    salto["causa"] = (
                        f"{nome(k)} " + ("entrou devendo" if k not in ca else "zerou" if k not in cb
                                         else "subiu" if d > 0 else "caiu") + f" {_rs(d)}")
                    texto += f" Principal: {nome(k)}, {'+' if d > 0 else '−'}{_rs(d)}"
                    if k not in ca:
                        texto += " (não tinha saldo antes)"
                    elif k not in cb:
                        texto += " (zerou)"
                    texto += "."
            texto += (" Confira a venda e o limite do cliente." if subiu
                      else " Confira se o recebimento entrou no caixa ou no banco.")
            var_postos.append((abs(depois - antes), texto, not subiu))

        for k in set(ca) | set(cb):
            # posto que apareceu ou sumiu do arquivo não é variação do cliente
            if k[0] not in fa or k[0] not in fb or (b["id"], k) in ja_citados:
                continue
            antes, depois = ca.get(k, 0.0), cb.get(k, 0.0)
            if not _brusca(antes, depois, VAR_CLIENTE_VALOR, VAR_CLIENTE_PCT):
                continue
            oque = ("passou a dever" if not antes else "zerou" if not depois
                    else "subiu" if depois > antes else "caiu")
            texto = f"{nome(k)} ({posto(k[0])}) {oque} {_rs(depois - antes)}"
            if antes and depois:
                texto += f"{_pct(depois, antes)}: {_rs(antes)} → {_rs(depois)}"
            var_clientes.append((abs(depois - antes), f"{texto}, {periodo}.", depois < antes))
    grupo("Variação brusca de posto nas últimas importações", var_postos)
    grupo("Variação brusca de cliente nas últimas importações", var_clientes)

    # de cada lado, o maior salto em reais e o maior em proporção
    for subiu in (True, False):
        lado = [x for x in saltos if (x["depois"] > x["antes"]) == subiu]
        if not lado:
            continue
        em_reais = max(lado, key=lambda x: abs(x["depois"] - x["antes"]))
        em_pct = max(lado, key=lambda x: abs(x["depois"] - x["antes"]) / (x["antes"] or 1))
        for x in [em_reais] + ([em_pct] if em_pct is not em_reais else []):
            destaque(posto(x["posto"]),
                     f"{'subiu' if subiu else 'caiu'} {_rs(x['depois'] - x['antes'])}"
                     f"{_pct(x['depois'], x['antes'])} em {x['data']:%d/%m}"
                     + (f": {x['causa']}." if x["causa"] else ".")
                     + ("" if subiu else " Confira se o dinheiro entrou."),
                     "ruim" if subiu else "bom")

    if mes:
        cli_mes = clientes[mes["id"]]
        itens = []
        for k, saldo in cli_hoje.items():
            antes = cli_mes.get(k, 0.0)
            if k[0] in filiais[mes["id"]] and saldo > antes and \
                    _brusca(antes, saldo, CRESC_MES_VALOR, CRESC_MES_PCT):
                itens.append((saldo - antes,
                              f"{nome(k)} ({posto(k[0])}): "
                              + (f"{_rs(antes)} → {_rs(saldo)}{_pct(saldo, antes)}." if antes
                                 else f"não tinha saldo e hoje deve {_rs(saldo)}.")))
        if itens:
            maiores_altas = sorted(itens, key=lambda x: -x[0])[:2]
            destaque("Dívida crescendo rápido",
                     f"{len(itens)} cliente{'s' if len(itens) > 1 else ''} desde {mes['data']:%d/%m}. "
                     + " ".join(t for _, t in maiores_altas))
        grupo(f"Dívida crescendo rápido desde {mes['data']:%d/%m}", itens)

    # saldo idêntico: nem compra nem paga
    cur.execute("""
        SELECT i.data_referencia AS data, UPPER(c.nome_filial_import) AS filial,
               BTRIM(SPLIT_PART(c.cliente, ' - ', 1)) AS codigo, SUM(c.saldo) AS saldo
        FROM fiado_clientes c
        JOIN fiado_importacoes i ON i.id = c.id_importacao
        WHERE i.cod_empresa = %s
          AND (UPPER(c.nome_filial_import), BTRIM(SPLIT_PART(c.cliente, ' - ', 1))) IN (
              SELECT UPPER(nome_filial_import), BTRIM(SPLIT_PART(cliente, ' - ', 1)) FROM fiado_clientes
              WHERE id_importacao = %s AND saldo >= %s)
        GROUP BY 1, 2, 3
    """, (cod_empresa, ultima["id"], PARADO_VALOR))
    historico = defaultdict(dict)
    for r in cur.fetchall():
        historico[(r["filial"], r["codigo"])][r["data"]] = float(r["saldo"] or 0)
    itens = []
    for k, por_data in historico.items():
        saldo = cli_hoje.get(k, 0.0)
        desde = ultima["data"]
        for i in reversed(importacoes):
            if abs(por_data.get(i["data"], 0.0) - saldo) > 0.01:
                break
            desde = i["data"]
        parado = (ultima["data"] - desde).days
        if saldo >= PARADO_VALOR and parado >= DIAS_MES:
            itens.append((saldo, f"{nome(k)} ({posto(k[0])}): {_rs(saldo)} sem mudar "
                                 f"desde {'pelo menos ' if desde == importacoes[0]['data'] else ''}"
                                 f"{desde:%d/%m/%Y} ({parado} dias)."))
    if itens:
        varios = len(itens) > 1
        destaque("Saldo parado",
                 f"{len(itens)} cliente{'s' if varios else ''} há 30 dias ou mais com o mesmo valor, "
                 f"somando {_rs(sum(v for v, _ in itens))}. {'O maior: ' if varios else ''}"
                 f"{max(itens, key=lambda x: x[0])[1]}")
    grupo("Saldo parado há 30 dias ou mais: não compra nem paga", itens)

    equipe = [(saldo, f"{nome(k)} ({posto(k[0])}): {_rs(saldo)}.")
              for k, saldo in cli_hoje.items()
              if saldo >= EQUIPE_VALOR and _RE_EQUIPE.search(nome(k))]
    if equipe:
        destaque("Gente da equipe devendo",
                 " ".join(t for _, t in sorted(equipe, key=lambda x: -x[0])[:2]))
    grupo("Fiado em nome de gente da equipe", equipe)

    destaques.sort(key=lambda x: x["tom"] == "bom")     # as más notícias primeiro

    # ---------- acompanhar (não é alerta) ----------
    acompanhar = []
    for k, saldo in cli_hoje.items():
        do_posto = fil_hoje.get(k[0], 0.0)
        if saldo >= CONCENTRACAO_VALOR and do_posto > 0 and saldo / do_posto >= CONCENTRACAO_PCT:
            acompanhar.append((saldo, f"{posto(k[0])}: {nome(k)} responde por "
                                      f"{saldo / do_posto * 100:.0f}% do fiado do posto ({_rs(saldo)})."))

    return {
        "data": ultima["data"],
        "destaques": destaques,
        "resumo": resumo,
        "grupos": grupos,
        "acompanhar": [t for _, t in sorted(acompanhar, key=lambda x: -x[0])],
        "qtd_alertas": sum(not t["bom"] for g in grupos for t in g["itens"]),
        "qtd_boas": sum(t["bom"] for g in grupos for t in g["itens"]),
    }
