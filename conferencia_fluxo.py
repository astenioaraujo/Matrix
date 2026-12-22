"""Checagem de Caixas e Saldos contra o Fluxo de Caixa analítico (só leitura).

Usado por conferencia_diaria.py. Só confere um dia se o fluxo daquele posto foi
importado já no dia útil seguinte (ou depois): antes disso ele ainda não traz o
dia inteiro. Três checagens, por posto e dia:
  1. despesas do caixa (Conferir Caixas) x saídas do fluxo, item a item;
  2. compra de combustível (Operações) x conta 2.01.01;
  3. despesas informadas em Saldos x saídas do fluxo, no total do período (a de
     segunda-feira leva também o fim de semana).
"""
import itertools
import re
import unicodedata
from collections import defaultdict
from datetime import timedelta

LIMITE_ITEM = 50        # R$: item sem par entre caixa e fluxo
LIMITE_SALDOS = 100     # R$: despesas de Saldos x fluxo
LIMITE_COMPRA = 5       # R$
VIZINHOS = 3            # dias para achar o mesmo item lançado em outra data

COMBUSTIVEL = "2.01.01"
FROTA = "2.03.11"       # gerado pela venda: está em Saldos, mas não no caixa
# Contas que o caixa lança como despesa. As demais saídas (taxas de cartão,
# transferências, descontos, vales) nunca passam pelas despesas do caixa.
DO_CAIXA = ("2.02.", "2.03.", "2.04.06", "2.06.12", "2.06.14", "2.06.16", "2.06.21", "2.08.04")
FORA_DO_CAIXA = (FROTA, "2.03.20")
SO_SALDOS = {FROTA: "abastecimento da frota", "2.01.06": "mercadoria para revenda",
             "2.04.01": "compra de posto", "2.04.03": "compra de veículo"}
COMUNS = {"PGTO", "PAGAMENTO", "PAGTO", "SALARIO", "DECIMO", "FRENTISTA", "POSTO", "COMPRA",
          "FOLGUISTA", "DIARIA", "TARIFA", "PARA", "DESPESA", "MATERIAL"}


def rs(v):
    return f"{v:,.2f}".replace(",", "_").replace(".", ",").replace("_", ".")


def _palavras(texto):
    t = unicodedata.normalize("NFKD", texto or "").encode("ascii", "ignore").decode().upper()
    return {p for p in re.findall(r"[A-Z]{4,}", t)} - COMUNS


def _nome(texto):
    return " ".join((texto or "").split())[:70] or "sem descrição"


def _do_caixa(conta):
    return conta.startswith(DO_CAIXA) and not conta.startswith(FORA_DO_CAIXA)


def _tirar_pares(caixa, fluxo, desloca):
    """Casa por posto + valor, com a data deslocada; devolve os pares."""
    livres = defaultdict(list)
    for x in fluxo:
        if not x["par"]:
            livres[(x["f"], x["data"], x["v"])].append(x)
    pares = []
    for c in caixa:
        if c["par"]:
            continue
        fila = livres.get((c["f"], c["data"] + timedelta(desloca), c["v"]))
        if fila:
            # Entre valores iguais, prefere a descrição mais parecida.
            x = max(fila, key=lambda y: (_do_caixa(y["conta"]), len(_palavras(y["d"]) & _palavras(c["d"]))))
            fila.remove(x)
            c["par"] = x["par"] = True
            pares.append((c, x))
    return pares


def _tirar_somas(um, varios):
    """Um item de um lado igual à soma de 2 ou 3 do outro (lançamento dividido)."""
    for a in um:
        livres = [b for b in varios if not b["par"]][:14]
        for n in (2, 3):
            achou = next((g for g in itertools.combinations(livres, n)
                          if abs(sum(b["v"] for b in g) - a["v"]) < 0.01), None)
            if achou:
                a["par"] = True
                for b in achou:
                    b["par"] = True
                break


def conferir_fluxo(q, emp, dias, uteis, eh_util, nome, anota, avisos):
    """dias: dias fechados; uteis: os dias úteis entre eles."""
    if not dias:
        return
    ini, fim = min(dias), max(dias)
    primeiro_util = min(uteis) if uteis else ini
    anterior = primeiro_util - timedelta(1)
    while not eh_util(anterior):
        anterior -= timedelta(1)
    de, ate = min(ini - timedelta(VIZINHOS), anterior), fim + timedelta(VIZINHOS)

    # --------- o fluxo está atualizado? ---------
    importado = {(r["ano"], r["mes"], r["cod_filial"]): r["em"] for r in q(
        """SELECT ano, mes, cod_filial, MAX(criado_em) - INTERVAL '3 hours' em
             FROM lancamentos_detalhamento
            WHERE cod_empresa=%s AND (ano*100+mes) BETWEEN %s AND %s GROUP BY 1,2,3""",
        emp, de.year * 100 + de.month, ate.year * 100 + ate.month)}

    def seguinte_util(d):
        d += timedelta(1)
        while not eh_util(d):
            d += timedelta(1)
        return d

    def atualizado(d, f):
        em = importado.get((d.year, d.month, f))
        return em is not None and em.date() >= seguinte_util(d)

    validos = {(d, f) for d in dias for f in nome if atualizado(d, f)}
    if not validos:
        ultima = max((v for v in importado.values()), default=None)
        avisos.append("FLUXO DE CAIXA NÃO ATUALIZADO: checagem pelo fluxo não foi feita. Última importação: "
                      + (f"{ultima:%d/%m às %H:%M}" if ultima else "nenhuma no período") + ".")
        return
    for d in dias:
        fora = [nome[f] for f in nome if (d, f) not in validos]
        if len(fora) == len(nome):
            avisos.append(f"Fluxo não atualizado para {d:%d/%m}: dia não conferido pelo fluxo.")
        elif fora:
            avisos.append(f"Fluxo não atualizado para {d:%d/%m} em: {', '.join(fora)} (não conferidos).")
    ultima = max(importado.values())
    avisos.append(f"Fluxo de caixa atualizado em {ultima:%d/%m às %H:%M}: checagem feita.")

    # --------- dados ---------
    fluxo = [{"data": r["data"], "f": r["cod_filial"], "conta": r["codigo_conta"] or "",
              "d": r["descricao"], "v": round(-float(r["valor"]), 2), "par": False}
             for r in q("""SELECT data, cod_filial, codigo_conta, descricao, valor
                             FROM lancamentos_detalhamento
                            WHERE cod_empresa=%s AND data BETWEEN %s AND %s AND valor < 0
                              AND codigo_conta LIKE '2.%%'
                              AND COALESCE(complemento,'') <> 'Reclassificação de lançamento'""", emp, de, ate)
             if r["cod_filial"] in nome]
    caixa, zerados, detalhado = [], defaultdict(list), defaultdict(float)
    for r in q("""SELECT d.data, d.cod_filial, d.id_controle, d.observacao, d.valor
                    FROM caixas_controles_detalhe d
                    JOIN caixas_controles_adicionais c ON c.id=d.id_controle
                   WHERE d.cod_empresa=%s AND c.tipo='DESPESA' AND d.data BETWEEN %s AND %s""", emp, de, ate):
        v = round(float(r["valor"] or 0), 2)
        detalhado[(r["data"], r["cod_filial"], r["id_controle"])] += v
        if v:
            caixa.append({"data": r["data"], "f": r["cod_filial"], "d": r["observacao"], "v": v, "par": False})
        else:
            zerados[(r["data"], r["cod_filial"])].append(r["observacao"])
    for r in q("""SELECT v.data, v.cod_filial, v.id_controle, c.nome, v.valor
                    FROM caixas_controles_valores v
                    JOIN caixas_controles_adicionais c ON c.id=v.id_controle
                   WHERE v.cod_empresa=%s AND c.tipo='DESPESA' AND v.data BETWEEN %s AND %s""", emp, de, ate):
        resto = round(float(r["valor"] or 0) - detalhado[(r["data"], r["cod_filial"], r["id_controle"])], 2)
        if resto > 0.01:
            caixa.append({"data": r["data"], "f": r["cod_filial"], "d": f"{r['nome']} (sem detalhamento)",
                          "v": resto, "par": False})
    caixa = [c for c in caixa if c["f"] in nome]

    # --------- 1. despesas do caixa x fluxo ---------
    gastos = [x for x in fluxo if x["conta"] != COMBUSTIVEL]
    _tirar_pares(caixa, gastos, 0)
    for d, f in {(c["data"], c["f"]) for c in caixa if not c["par"]}:
        a = [c for c in caixa if (c["data"], c["f"]) == (d, f) and not c["par"]]
        b = [x for x in gastos if (x["data"], x["f"]) == (d, f) and not x["par"] and _do_caixa(x["conta"])]
        if a and b and abs(sum(x["v"] for x in a) - sum(x["v"] for x in b)) < 0.01:
            for x in a + b:
                x["par"] = True
            continue
        _tirar_somas(a, b)
        _tirar_somas([x for x in b if not x["par"]], a)
    for n in range(1, VIZINHOS + 1):
        for s in (n, -n):
            for c, x in _tirar_pares(caixa, gastos, s):
                if (c["data"], c["f"]) in validos and c["v"] >= LIMITE_ITEM:
                    anota(c["f"], "Fluxo", c["data"], f"despesa em datas diferentes: {_nome(c['d'])}, R$ {rs(c['v'])}, "
                                                      f"caixa {c['data']:%d/%m}, fluxo {x['data']:%d/%m}")

    so_caixa = [c for c in caixa if not c["par"] and (c["data"], c["f"]) in validos]
    so_fluxo = [x for x in gastos if not x["par"] and (x["data"], x["f"]) in validos and _do_caixa(x["conta"])]
    for c in so_caixa:
        # Mesmo valor e dia em outro posto, ou mesmo assunto com valor parecido.
        outro = next((x for x in so_fluxo if not x["par"] and x["data"] == c["data"] and x["v"] == c["v"]
                      and c["v"] >= LIMITE_ITEM), None)
        if outro:
            c["par"] = outro["par"] = True
            anota(c["f"], "Fluxo", c["data"], f"despesa em postos diferentes: {_nome(c['d'])}, R$ {rs(c['v'])}, "
                                              f"no caixa de {nome[c['f']]}, no fluxo de {nome[outro['f']]}")
            continue
        perto = next((x for x in so_fluxo if not x["par"] and (x["data"], x["f"]) == (c["data"], c["f"])
                      and abs(x["v"] - c["v"]) <= 0.3 * c["v"] and _palavras(x["d"]) & _palavras(c["d"])), None)
        if perto:
            c["par"] = perto["par"] = True
            if abs(perto["v"] - c["v"]) >= 5:
                anota(c["f"], "Fluxo", c["data"], f"despesa com valor diferente: {_nome(c['d'])}, "
                                                  f"caixa R$ {rs(c['v'])}, fluxo R$ {rs(perto['v'])}")
    for c in so_caixa:
        if not c["par"] and c["v"] >= LIMITE_ITEM:
            anota(c["f"], "Fluxo", c["data"], f"despesa no caixa e não no fluxo: {_nome(c['d'])}, R$ {rs(c['v'])}")
    for x in so_fluxo:
        if x["par"] or x["v"] < LIMITE_ITEM:
            continue
        zero = any(_palavras(z) & _palavras(x["d"]) for z in zerados[(x["data"], x["f"])])
        anota(x["f"], "Fluxo", x["data"], f"despesa no fluxo e {'com valor zerado' if zero else 'não'} no caixa: "
                                          f"{_nome(x['d'])}, R$ {rs(x['v'])}")

    # --------- 2. compra de combustível x fluxo ---------
    comprado, pago = defaultdict(float), defaultdict(float)
    for r in q("""SELECT data_compra d, cod_filial f, SUM(quantidade_comprada*preco_unitario) v
                    FROM compras_combustiveis
                   WHERE cod_empresa=%s AND cod_filial IS NOT NULL AND data_compra BETWEEN %s AND %s
                   GROUP BY 1,2""", emp, ini, fim):
        comprado[(r["d"], r["f"])] = float(r["v"] or 0)
    for x in fluxo:
        if x["conta"] == COMBUSTIVEL:
            pago[(x["data"], x["f"])] += x["v"]
    for d, f in sorted(validos):
        a, b = comprado[(d, f)], pago[(d, f)]
        if abs(a - b) > LIMITE_COMPRA:
            anota(f, "Fluxo", d, f"compra de combustível: Operações R$ {rs(a)}, fluxo R$ {rs(b)} (diferença {rs(a - b)})")

    # --------- 3. despesas de Saldos x fluxo ---------
    info = {(r["data"], r["cod_filial"]): r for r in q(
        """SELECT data, cod_filial, despesas, despesas_caixa, aplicacoes_antecipacoes
             FROM valores_informados WHERE cod_empresa=%s AND data BETWEEN %s AND %s""", emp, ini, fim)}
    # Por posto, no período inteiro: valor lançado em Saldos um dia depois se
    # compensa e não vira dois erros.
    for f in nome:
        saldos_t, itens_t, detalhe, em_branco = 0.0, [], [], []
        for d in uteis:
            if (d, f) not in validos or (d, f) not in info:
                continue
            ant = d - timedelta(1)
            while not eh_util(ant):
                ant -= timedelta(1)
            r = info[(d, f)]
            # O sinal trocado já é apontado na conferência de Saldos.
            despesas = abs(float(r["despesas"] or 0)) + abs(float(r["despesas_caixa"] or 0))
            com_aplicacao = despesas + abs(float(r["aplicacoes_antecipacoes"] or 0))
            itens = [dict(x, util=d) for x in fluxo if x["f"] == f and ant < x["data"] <= d
                     and (_do_caixa(x["conta"]) or x["conta"] in SO_SALDOS)]
            total = sum(x["v"] for x in itens)
            valor = min((despesas, com_aplicacao), key=lambda v: abs(v - total))
            saldos_t += valor
            itens_t += itens
            if abs(valor - total) > LIMITE_SALDOS:
                detalhe.append((d, valor, total))
                if not valor:
                    em_branco.append(d)
        total_t = sum(x["v"] for x in itens_t)
        falta = total_t - saldos_t
        if not detalhe or abs(falta) <= LIMITE_SALDOS:
            continue
        # O que falta é exatamente um tipo de gasto, o fim de semana ou um item?
        partes = {rot: sum(x["v"] for x in itens_t if x["conta"] == c) for c, rot in SO_SALDOS.items()}
        partes["saídas de fim de semana ou feriado"] = sum(x["v"] for x in itens_t if x["data"] != x["util"])
        partes = {k: v for k, v in partes.items() if v}
        motivo = ""
        if len(em_branco) == len(detalhe):
            motivo = "; em branco em Saldos"
        else:
            g = next((g for n in range(1, len(partes) + 1) for g in itertools.combinations(partes, n)
                      if abs(falta - sum(partes[k] for k in g)) < 1), None)
            iguais = sorted((x for x in itens_t if abs(falta - x["v"]) < 1), key=lambda x: x["par"])
            if g:
                motivo = "; falta " + " e ".join(g)
            elif iguais:
                motivo = f"; falta {_nome(iguais[0]['d'])}"
        dias_txt = "" if len(detalhe) == 1 else " Por dia: " + ", ".join(
            f"{d:%d/%m} Saldos {rs(a)} x fluxo {rs(b)}" for d, a, b in detalhe)
        anota(f, "Fluxo", detalhe[-1][0], f"despesas em Saldos R$ {rs(saldos_t)}, no fluxo R$ {rs(total_t)} "
                                          f"(diferença {rs(-falta)}{motivo}).{dias_txt}")
