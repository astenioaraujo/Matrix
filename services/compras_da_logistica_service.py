"""Pedidos da Logística → compras de Operações, por dia do pedido.

Cada item de carregamento FECHADO vira uma compra em `compras_combustiveis`. A
compra que já está lá e ficou diferente do pedido é SOBRESCRITA (litros, preço,
distribuidora, data), tenha sido enviada pelo botão ou digitada à mão (decisão
do cliente, 23/12/2026). A exceção é a FILIAL: a Logística tem o posto que
recebe, e a compra é da filial que compra (Santana → Paratibe); a que foi
ajustada em Informar Compras fica. `logistica_compras_operacoes` guarda o que
foi enviado, para saber qual compra é de qual pedido.

Nunca mexe em compra FECHADA (toda descarregada) nem em dia bloqueado, não
baixa os litros para menos do que já foi descarregado ou emprestado, e nunca
exclui: item que saiu do pedido é só avisado. Compra digitada de OUTRA
distribuidora é outra compra, não a do pedido.
"""

import hashlib
from decimal import Decimal

from psycopg2.extras import execute_values

from services.bloqueios_service import data_limite_bloqueio, datas_bloqueadas

SITUACOES = {
    "ALTERAR": "Vai alterar",
    "INCLUIR": "Vai incluir",
    "CONFERIR": "Conferir em Compras",
    "SAIU": "Saiu do pedido",
    "FECHADA": "Compra fechada, não muda",
    "AJUSTADA": "Igual, em outra filial",
    "SO_OPERACOES": "Só em Operações",
    "IGUAL": "Já está igual",
}
_ORDEM = list(SITUACOES)
_GRAVAM = ("ALTERAR", "INCLUIR")
_CAMPOS = ("dia", "cod_filial", "id_fornecedor", "qtd", "preco")


def _dif(a, b):
    """Campos em que os dois registros diferem (preço com 4 casas)."""
    return {c for c in _CAMPOS if (round(a[c], 4) != round(b[c], 4) if c == "preco" else a[c] != b[c])}


def _ler(cur, cod_empresa, dias):
    cur.execute("""
        SELECT c.id_carregamento, c.numero, c.data_pedido AS dia, c.id_fornecedor, f.nome_fornecedor AS fornecedor,
               i.cod_filial, fi.nome_filial AS filial, btrim(i.cod_produto::text) AS cod_produto,
               cb.descricao AS produto, COALESCE(i.quantidade, 0) AS qtd, COALESCE(i.preco_unitario, 0) AS preco
        FROM logistica_carregamentos c
        JOIN logistica_carregamentos_itens i ON i.id_carregamento = c.id_carregamento
        LEFT JOIN fornecedores_combustiveis f ON f.id_fornecedor = c.id_fornecedor
        LEFT JOIN filiais fi ON fi.cod_empresa = i.cod_empresa AND fi.cod_filial = i.cod_filial
        LEFT JOIN combustiveis cb ON cb.cod_empresa = i.cod_empresa
                                 AND btrim(cb.cod_produto::text) = btrim(i.cod_produto::text)
        WHERE c.cod_empresa = %s AND c.data_pedido = ANY(%s) AND c.situacao = 'FECHADO'
        ORDER BY c.numero, i.ordem, i.id_carregamento_item
    """, (cod_empresa, dias))
    pedidos = cur.fetchall()
    # a compra vinculada pertence ao dia do pedido dela, mesmo que ele tenha mudado
    cur.execute("""
        SELECT cc.id_compra, cc.data_compra AS dia, cc.id_fornecedor, f.nome_fornecedor AS fornecedor,
               cc.cod_filial, COALESCE(fi.nome_filial, cg.nome) AS filial,
               btrim(cc.cod_produto::text) AS cod_produto, cb.descricao AS produto,
               COALESCE(cc.quantidade_comprada, 0) AS qtd, COALESCE(cc.preco_unitario, 0) AS preco,
               cc.status, cc.atualizado_em, COALESCE(c.data_pedido, cc.data_compra) AS dia_tela,
               c.situacao AS situacao_carregamento, c.numero,
               v.id_carregamento, v.data_pedido AS v_dia, v.cod_filial AS v_filial, v.cod_produto AS v_produto,
               v.id_fornecedor AS v_fornecedor, v.quantidade AS v_qtd, v.preco_unitario AS v_preco,
               COALESCE((SELECT SUM(d.quantidade_descarregada) FROM descarregos_combustiveis d
                         WHERE d.cod_empresa = cc.cod_empresa AND d.id_compra = cc.id_compra), 0) AS descarregado,
               COALESCE((SELECT SUM(e.quantidade_liberada) FROM emprestimos_medicoes_descarregos e
                         WHERE e.cod_empresa = cc.cod_empresa AND e.id_compra = cc.id_compra
                           AND e.status = 'ATIVO'), 0) AS emprestado
        FROM compras_combustiveis cc
        LEFT JOIN logistica_compras_operacoes v ON v.id_compra = cc.id_compra
        LEFT JOIN logistica_carregamentos c ON c.id_carregamento = v.id_carregamento
        LEFT JOIN fornecedores_combustiveis f ON f.id_fornecedor = cc.id_fornecedor
        LEFT JOIN filiais fi ON fi.cod_empresa = cc.cod_empresa AND fi.cod_filial = cc.cod_filial
        LEFT JOIN operacoes_coligadas cg ON cg.id_coligada = cc.id_coligada
        LEFT JOIN combustiveis cb ON cb.cod_empresa = cc.cod_empresa
                                 AND btrim(cb.cod_produto::text) = btrim(cc.cod_produto::text)
        WHERE cc.cod_empresa = %s AND (cc.data_compra = ANY(%s) OR c.data_pedido = ANY(%s))
          AND (cc.id_coligada IS NULL OR v.id_compra IS NOT NULL)
        ORDER BY cc.id_compra
    """, (cod_empresa, dias, dias))
    compras = cur.fetchall()
    for c in compras:
        c["enviado"] = None if c["id_carregamento"] is None else {
            "dia": c["v_dia"], "cod_filial": c["v_filial"], "cod_produto": c["v_produto"],
            "id_fornecedor": c["v_fornecedor"], "qtd": c["v_qtd"], "preco": c["v_preco"]}
    cur.execute("""SELECT data_pedido AS dia, numero FROM logistica_carregamentos
                   WHERE cod_empresa = %s AND data_pedido = ANY(%s) AND situacao <> 'FECHADO' ORDER BY numero""",
                (cod_empresa, dias))
    return pedidos, compras, cur.fetchall()


def _avaliar(p, c):
    """(situação, campos a gravar): o pedido sobrescreve a compra, menos a filial.

    A filial só acompanha o pedido quando mudou na Logística e ninguém a ajustou
    em Informar Compras.
    """
    enviado = c["enviado"]
    gravar = _dif(p, c)
    filial_mudou = enviado and p["cod_filial"] != enviado["cod_filial"] and c["cod_filial"] == enviado["cod_filial"]
    if not filial_mudou:
        gravar.discard("cod_filial")
    if not gravar:
        return ("AJUSTADA" if _dif(p, c) else "IGUAL"), set()
    if c["status"] == "FECHADA":
        return "FECHADA", set()
    usado = max(c["descarregado"], c["emprestado"])
    if (usado and "cod_filial" in gravar) or ("qtd" in gravar and p["qtd"] < usado):
        return "CONFERIR", set()
    return "ALTERAR", gravar


def _conferir(pedidos, compras):
    linhas, faltam, livres = [], list(pedidos), list(compras)

    def casar(regra, avaliar):
        nonlocal faltam
        restantes = []
        for p in faltam:
            c = next((c for c in livres if regra(p, c)), None)
            if c is None:
                restantes.append(p)
                continue
            livres.remove(c)
            situacao, campos = avaliar(p, c)
            linhas.append({"situacao": situacao, "pedido": p, "compra": c, "campos": campos})
        faltam = restantes

    def do_pedido(p, c):
        e = c["enviado"]
        return e and c["id_carregamento"] == p["id_carregamento"] and e["cod_produto"] == p["cod_produto"]

    # 1. as já enviadas: do casamento mais certo para o mais frouxo
    casar(lambda p, c: do_pedido(p, c) and not _dif(p, c["enviado"]), _avaliar)
    casar(lambda p, c: do_pedido(p, c) and c["enviado"]["cod_filial"] == p["cod_filial"], _avaliar)
    casar(lambda p, c: do_pedido(p, c) and c["enviado"]["qtd"] == p["qtd"], _avaliar)

    # 2. as digitadas à mão
    def solta(p, c):
        return not c["enviado"] and c["cod_produto"] == p["cod_produto"] and c["id_fornecedor"] == p["id_fornecedor"]

    casar(lambda p, c: solta(p, c) and not _dif(p, c), _avaliar)
    casar(lambda p, c: solta(p, c) and _dif(p, c) == {"cod_filial"}, _avaliar)
    casar(lambda p, c: solta(p, c) and p["cod_filial"] == c["cod_filial"] and p["qtd"] == c["qtd"], _avaliar)
    casar(lambda p, c: solta(p, c) and p["cod_filial"] == c["cod_filial"], _avaliar)
    casar(lambda p, c: solta(p, c) and p["qtd"] == c["qtd"], _avaliar)

    linhas += [{"situacao": "INCLUIR", "pedido": p, "compra": None, "campos": set()} for p in faltam]
    for c in livres:
        if c["enviado"] and c["situacao_carregamento"] != "FECHADO":
            continue                    # reaberto na Logística: espera fechar de novo
        linhas.append({"situacao": "SAIU" if c["enviado"] else "SO_OPERACOES", "pedido": None, "compra": c,
                       "campos": set()})
    linhas.sort(key=lambda l: (_ORDEM.index(l["situacao"]), (l["pedido"] or {}).get("numero") or 0,
                               (l["pedido"] or l["compra"])["cod_filial"] or 0))
    return linhas


def _somar(itens):
    return {"n": len(itens), "litros": sum((i["qtd"] for i in itens), Decimal(0)),
            "valor": sum((i["qtd"] * i["preco"] for i in itens), Decimal(0))}


def _assinatura(linhas):
    """Muda se o pedido ou a compra mudarem entre a conferência e a gravação."""
    partes = []
    for l in linhas:
        p, c = l["pedido"], l["compra"]
        partes.append(repr((l["situacao"], p and (p["id_carregamento"], p["cod_produto"], [str(p[f]) for f in _CAMPOS]),
                            c and (c["id_compra"], str(c["atualizado_em"]), str(c["descarregado"])))))
    return hashlib.sha256("\n".join(sorted(partes)).encode()).hexdigest()


def conferir_dias(cur, cod_empresa, dias):
    """{dia: conferência}. `cur` precisa ser RealDictCursor."""
    pedidos, compras, abertos = _ler(cur, cod_empresa, dias)
    bloqueadas = datas_bloqueadas(cur, cod_empresa, set(dias) | {c["dia"] for c in compras})
    resultado = {}
    for dia in dias:
        do_dia = [c for c in compras if c["dia_tela"] == dia]
        peds = [p for p in pedidos if p["dia"] == dia]
        linhas = _conferir(peds, do_dia)
        resultado[dia] = {
            "linhas": linhas,
            "contagem": [(s, nome, sum(l["situacao"] == s for l in linhas)) for s, nome in SITUACOES.items()],
            "logistica": _somar(peds),
            "operacoes": _somar(do_dia),
            "abertos": [a["numero"] for a in abertos if a["dia"] == dia],
            "bloqueada": dia in bloqueadas or any(l["situacao"] == "ALTERAR" and l["compra"]["dia"] in bloqueadas
                                                  for l in linhas),
            "a_gravar": sum(l["situacao"] in _GRAVAM for l in linhas),
            "tudo_igual": bool(linhas) and all(l["situacao"] == "IGUAL" for l in linhas),
            "assinatura": _assinatura(linhas),
        }
    return resultado


def situacao_dos_envios(cur, cod_empresa, ids):
    """Segunda verificação, além da ciência: o pedido de agora × a compra enviada.

    Devolve ({id_carregamento: {"em", "diferente"}}, [dias com diferença]). Os
    carregamentos de `ids` já enviados ganham a marca; a comparação cobre os
    dias que ainda podem ser lançados (depois disso, bloqueio automático).
    """
    limite = data_limite_bloqueio()
    cur.execute("""
        SELECT v.id_carregamento, c.data_pedido AS dia, MAX(v.atualizado_em) AS em
        FROM logistica_compras_operacoes v
        JOIN logistica_carregamentos c ON c.id_carregamento = v.id_carregamento
        WHERE v.cod_empresa = %s AND (v.id_carregamento = ANY(%s) OR c.data_pedido >= %s)
        GROUP BY 1, 2
    """, (cod_empresa, ids, limite))
    envios = {r["id_carregamento"]: {"em": r["em"], "dia": r["dia"], "diferente": False} for r in cur.fetchall()}
    dias = sorted({e["dia"] for e in envios.values() if e["dia"] >= limite})
    alterados = []
    for dia, r in (conferir_dias(cur, cod_empresa, dias) if dias else {}).items():
        for l in r["linhas"]:
            p, c = l["pedido"], l["compra"]
            if l["situacao"] in ("ALTERAR", "SAIU", "FECHADA") or (l["situacao"] == "CONFERIR" and c["enviado"]):
                envio = envios.get(c["id_carregamento"])
            elif l["situacao"] == "INCLUIR":        # item novo num pedido já enviado
                envio = envios.get(p["id_carregamento"])
            else:
                continue
            if envio:
                envio["diferente"] = True
                if dia not in alterados:
                    alterados.append(dia)
    return envios, alterados


def descarregos_dos_carregamentos(cur, cod_empresa, dias):
    """{id_carregamento: {"itens", "postos", "feitos", "faltam"}} dos fechados com pedido nesses dias.

    Cada item do pedido casa com a sua compra em Operações pela mesma regra da
    conferência (`_conferir`), e a compra diz o que já foi descarregado. O posto
    só conta como feito com todos os produtos dele descarregados. Só leitura.
    """
    if not dias:
        return {}
    pedidos, compras, _ = _ler(cur, cod_empresa, dias)
    ids = [c["id_compra"] for c in compras if c["descarregado"]]
    descargas = {}
    if ids:
        cur.execute("""
            SELECT d.id_compra, d.data_descarrego AS data, d.cod_filial_descarga AS cod_filial,
                   CASE WHEN d.id_venda_extra IS NOT NULL THEN 'Venda extra'
                        ELSE COALESCE(fi.nome_filial, cg.nome) END AS local
            FROM descarregos_combustiveis d
            LEFT JOIN filiais fi ON fi.cod_empresa = d.cod_empresa AND fi.cod_filial = d.cod_filial_descarga
            LEFT JOIN operacoes_coligadas cg ON cg.id_coligada = d.id_coligada
            WHERE d.cod_empresa = %s AND d.id_compra = ANY(%s)
            ORDER BY d.data_descarrego, d.id_descarrego
        """, (cod_empresa, ids))
        for d in cur.fetchall():
            descargas.setdefault(d["id_compra"], []).append(d)

    compra_do_item = {}
    for dia in dias:
        for l in _conferir([p for p in pedidos if p["dia"] == dia], [c for c in compras if c["dia_tela"] == dia]):
            if l["pedido"] and l["compra"]:
                compra_do_item[id(l["pedido"])] = l["compra"]

    resultado = {}
    for p in pedidos:
        c = compra_do_item.get(id(p))
        if c is None:
            situacao = "SEM_COMPRA"
        elif not c["descarregado"]:
            situacao = "FALTA"
        else:
            situacao = "FEITO" if c["descarregado"] >= c["qtd"] else "PARCIAL"
        feitas = descargas.get(c["id_compra"], []) if c else []
        resultado.setdefault(p["id_carregamento"], {"itens": []})["itens"].append({
            "cod_filial": p["cod_filial"], "filial": p["filial"], "produto": p["produto"], "qtd": p["qtd"],
            "descarregado": c["descarregado"] if c else 0, "situacao": situacao,
            "datas": sorted({d["data"] for d in feitas}),
            "outros_locais": sorted({d["local"] or "—" for d in feitas if d["cod_filial"] != p["cod_filial"]}),
        })
    for r in resultado.values():
        postos = {}
        for i in r["itens"]:
            postos.setdefault(i["cod_filial"], []).append(i)
        r["postos"] = len(postos)
        r["faltam"] = [{"filial": its[0]["filial"], "parcial": any(i["descarregado"] for i in its)}
                       for its in postos.values() if any(i["situacao"] != "FEITO" for i in its)]
        r["feitos"] = r["postos"] - len(r["faltam"])
    return resultado


def gravar_dia(cur, cod_empresa, dia, assinatura, id_usuario, filiais=None):
    """Inclui e altera o que a conferência mostrou. Sem commit.

    Devolve {"erro", "conferencia"} ou {"incluidas", "alteradas": [id_compra…]}.
    `filiais`: as do usuário (None = todas).
    """
    # um envio de cada vez por empresa: dois cliques não incluem em dobro
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"compras_da_logistica:{cod_empresa}",))
    r = conferir_dias(cur, cod_empresa, [dia])[dia]
    ids = [l["compra"]["id_compra"] for l in r["linhas"] if l["compra"]]
    if ids:
        cur.execute("SELECT id_compra FROM compras_combustiveis WHERE id_compra = ANY(%s) ORDER BY id_compra FOR UPDATE",
                    (ids,))
        cur.fetchall()
        r = conferir_dias(cur, cod_empresa, [dia])[dia]
    if r["bloqueada"]:
        return {"erro": "Dia bloqueado em Operações: nada foi gravado.", "conferencia": r}
    if r["assinatura"] != assinatura:
        return {"erro": "Alguma coisa mudou desde a conferência. Nada foi gravado: confira de novo.", "conferencia": r}
    if filiais is not None:
        for l in r["linhas"]:
            if l["situacao"] in _GRAVAM and l["pedido"]["cod_filial"] not in filiais:
                return {"erro": f"Você não tem acesso à filial {l['pedido']['filial']}. Nada foi gravado.",
                        "conferencia": r}

    colunas = {"dia": "data_compra", "cod_filial": "cod_filial", "id_fornecedor": "id_fornecedor",
               "qtd": "quantidade_comprada", "preco": "preco_unitario"}
    novas = [l["pedido"] for l in r["linhas"] if l["situacao"] == "INCLUIR"]
    vinculos, alteradas = [], []
    if novas:
        # ids reservados antes: assim cada pedido sabe qual é a sua compra e a
        # inclusão vai numa ida só ao banco
        cur.execute("""SELECT nextval(pg_get_serial_sequence('public.compras_combustiveis', 'id_compra')) AS id
                       FROM generate_series(1, %s)""", (len(novas),))
        vinculos = list(zip([linha["id"] for linha in cur.fetchall()], novas))
        execute_values(cur, """
            INSERT INTO compras_combustiveis (id_compra, cod_empresa, data_compra, cod_filial, cod_produto,
                id_fornecedor, quantidade_comprada, preco_unitario, valor_comprado, status, criado_em, atualizado_em)
            VALUES %s
        """, [(id_compra, cod_empresa, p["dia"], p["cod_filial"], p["cod_produto"], p["id_fornecedor"],
               p["qtd"], p["preco"], p["qtd"] * p["preco"]) for id_compra, p in vinculos],
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ABERTA', NOW(), NOW())")
    for l in r["linhas"]:
        p, c = l["pedido"], l["compra"]
        if l["situacao"] == "ALTERAR":
            campos = sorted(l["campos"])
            novo = {f: p[f] if f in campos else c[f] for f in _CAMPOS}
            cur.execute(f"""
                UPDATE compras_combustiveis
                SET {', '.join(colunas[f] + ' = %s' for f in campos)}, valor_comprado = %s, atualizado_em = NOW()
                WHERE id_compra = %s AND cod_empresa = %s
            """, [novo[f] for f in campos] + [novo["qtd"] * novo["preco"], c["id_compra"], cod_empresa])
            alteradas.append(c["id_compra"])
        elif l["situacao"] not in ("IGUAL", "AJUSTADA") or (c["enviado"] and not _dif(p, c["enviado"])):
            continue            # sem compra correspondente, ou vínculo já em dia
        vinculos.append((c["id_compra"], p))
    if vinculos:
        execute_values(cur, """
            INSERT INTO logistica_compras_operacoes (cod_empresa, id_compra, id_carregamento, data_pedido, cod_filial,
                cod_produto, id_fornecedor, quantidade, preco_unitario, id_usuario)
            VALUES %s
            ON CONFLICT (id_compra) DO UPDATE SET
                id_carregamento = EXCLUDED.id_carregamento, data_pedido = EXCLUDED.data_pedido,
                cod_filial = EXCLUDED.cod_filial, cod_produto = EXCLUDED.cod_produto,
                id_fornecedor = EXCLUDED.id_fornecedor, quantidade = EXCLUDED.quantidade,
                preco_unitario = EXCLUDED.preco_unitario, id_usuario = EXCLUDED.id_usuario, atualizado_em = NOW()
        """, [(cod_empresa, id_compra, p["id_carregamento"], p["dia"], p["cod_filial"], p["cod_produto"],
               p["id_fornecedor"], p["qtd"], p["preco"], id_usuario) for id_compra, p in vinculos])
    return {"incluidas": len(novas), "alteradas": alteradas}
