"""Correção automática do custo irreal na importação de vendas diárias.

O WebPostos às vezes manda o custo de um produto, num posto e num dia, com um
valor que não é custo — em 13 e 14/12/2026 o Pocinhos I e a Catingueira (EMP010)
vieram com o custo igual ao preço de bomba (gasolina 6,32 contra ~4,90; S10
7,29 contra ~5,80), e a margem desses dias saiu negativa. O suporte do WebPostos
corrige na origem, mas sem pressa; o Matrix não pode ficar esperando.

A regra trabalha por grupo — posto × produto × dia —, porque o custo errado vale
para todas as linhas do dia, inclusive as vendidas acima dele (margem positiva,
mas errada). O grupo é corrigido quando:

1. alguma linha dele tem custo maior ou igual ao preço de venda (é o que dispara a
   suspeita: uma alta real de custo raramente passa do preço de bomba), e
2. o custo médio do dia passa em mais de `LIMITE_DESVIO_CUSTO` a mediana do
   custo dos dias vizinhos (até `JANELA_DIAS_VIZINHOS` para cada lado).

O custo novo é a média do dia bom mais próximo antes e do mais próximo depois
(um lado só, se só houver um). Os vizinhos vêm do próprio arquivo e, fora do
período dele, do que já está gravado em `vendas_diarias`. Só corrige custo alto:
venda abaixo de um custo normal (promoção, frota) continua na lista vermelha.
"""

from datetime import timedelta
from statistics import median

LIMITE_DESVIO_CUSTO = 0.10
JANELA_DIAS_VIZINHOS = 7

# Posição das colunas na tupla de COLUNAS_VENDAS_DIARIAS.
I_FILIAL, I_DATA, I_CODIGO, I_DESCRICAO = 1, 2, 4, 5
I_CUSTO, I_PRECO, I_QTD, I_VALOR, I_MARGEM = 6, 7, 8, 9, 10


def _chave_produto(codigo):
    texto = str(codigo or "").strip()
    return int(texto) if texto.isdigit() else texto


def corrigir_custos_irreais(cur, cod_empresa, dados, data_ini, data_fim):
    """Corrige `dados` no lugar e devolve a lista de correções feitas."""
    grupos = {}
    for i, row in enumerate(dados):
        chave = (row[I_FILIAL], _chave_produto(row[I_CODIGO]), row[I_DATA])
        g = grupos.setdefault(chave, {"idx": [], "qtd": 0.0, "custo_qtd": 0.0, "suspeito": False})
        g["idx"].append(i)
        qtd = float(row[I_QTD] or 0)
        custo = float(row[I_CUSTO] or 0)
        preco = float(row[I_PRECO] or 0)
        if qtd > 0:
            g["qtd"] += qtd
            g["custo_qtd"] += custo * qtd
        if preco > 0 and custo >= preco:
            g["suspeito"] = True

    if not any(g["suspeito"] for g in grupos.values()):
        return []

    # Custo médio do dia por posto × produto: arquivo primeiro, banco fora do período.
    serie = {}
    for (filial, produto, data), g in grupos.items():
        if g["qtd"] > 0:
            serie.setdefault((filial, produto), {})[data] = g["custo_qtd"] / g["qtd"]

    cur.execute("""
        SELECT cod_filial, codigo_produto, data,
               SUM(custo * quantidade) / SUM(quantidade)
        FROM vendas_diarias
        WHERE cod_empresa = %s
          AND data BETWEEN %s AND %s
          AND (data < %s OR data > %s)
          AND NOT venda_extra
          AND quantidade > 0
          AND custo > 0
        GROUP BY 1, 2, 3
    """, (
        cod_empresa,
        data_ini - timedelta(days=JANELA_DIAS_VIZINHOS),
        data_fim + timedelta(days=JANELA_DIAS_VIZINHOS),
        data_ini, data_fim,
    ))
    for filial, produto, data, custo in cur.fetchall():
        dias = serie.setdefault((int(filial), _chave_produto(produto)), {})
        dias.setdefault(data, float(custo))

    correcoes = []
    for (filial, produto, data), g in sorted(grupos.items(), key=lambda t: (str(t[0][0]), str(t[0][1]), t[0][2])):
        if not g["suspeito"] or g["qtd"] <= 0:
            continue

        custo_dia = g["custo_qtd"] / g["qtd"]
        vizinhos = {
            d: c for d, c in serie.get((filial, produto), {}).items()
            if d != data and abs((d - data).days) <= JANELA_DIAS_VIZINHOS
        }
        if not vizinhos:
            continue

        referencia = median(vizinhos.values())
        teto = referencia * (1 + LIMITE_DESVIO_CUSTO)
        if custo_dia <= teto:
            continue

        bons = {d: c for d, c in vizinhos.items() if c <= teto}
        antes = max((d for d in bons if d < data), default=None)
        depois = min((d for d in bons if d > data), default=None)
        usados = [d for d in (antes, depois) if d is not None]
        if not usados:
            continue
        novo = round(sum(bons[d] for d in usados) / len(usados), 4)

        primeira = dados[g["idx"][0]]
        margem_antes = 0.0
        margem_depois = 0.0
        for i in g["idx"]:
            row = list(dados[i])
            margem_antes += float(row[I_MARGEM] or 0)
            row[I_CUSTO] = novo
            row[I_MARGEM] = round(float(row[I_VALOR] or 0) - novo * float(row[I_QTD] or 0), 2)
            margem_depois += row[I_MARGEM]
            dados[i] = tuple(row)

        correcoes.append({
            "cod_filial": filial,
            "data": data,
            "codigo": primeira[I_CODIGO],
            "descricao": primeira[I_DESCRICAO],
            "custo_original": custo_dia,
            "custo_corrigido": novo,
            "referencias": usados,
            "linhas": len(g["idx"]),
            "quantidade": g["qtd"],
            "margem_antes": margem_antes,
            "margem_depois": margem_depois,
        })

    return correcoes
