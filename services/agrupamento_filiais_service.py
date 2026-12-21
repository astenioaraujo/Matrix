"""Agrupamento de filiais na leitura das vendas.

`filiais_agrupamentos` (migrations/criar_filiais_agrupamentos.sql) diz que uma
filial aparece dentro de outra — EMP012: LO GNV (7) dentro do LO (6). Nada é
regravado: as consultas trocam `cod_filial` pela expressão de `expr_filial()`,
e a lista de filiais da tela passa por `agrupar_lista_filiais()`, que tira a
absorvida e dá ao destino o nome dos dois ("LO + LO GNV").

Cuidado no SQL: agrupar por `GROUP BY cod_filial` com a expressão apelidada de
cod_filial agrupa pela coluna ORIGINAL (o Postgres prefere a coluna de entrada
ao apelido). Agrupe pela posição ou repita a expressão.
"""
from flask import g, has_app_context

from db import get_connection


def mapa_agrupamento(cod_empresa, cur=None):
    """{cod_filial_absorvida: cod_filial_destino} da empresa (cache por requisição)."""
    cod_empresa = str(cod_empresa or "").strip()
    cache = None
    if has_app_context():
        cache = g.setdefault("_agrupamento_filiais", {})
        if cod_empresa in cache:
            return cache[cod_empresa]

    def ler(c):
        c.execute("""
            SELECT cod_filial, cod_filial_destino
            FROM filiais_agrupamentos
            WHERE cod_empresa = %s
        """, (cod_empresa,))
        linhas = c.fetchall()
        return {
            int(l["cod_filial"] if isinstance(l, dict) else l[0]):
            int(l["cod_filial_destino"] if isinstance(l, dict) else l[1])
            for l in linhas
        }

    if cur is not None:
        mapa = ler(cur)
    else:
        conn = get_connection()
        c = conn.cursor()
        try:
            mapa = ler(c)
        finally:
            c.close()
            conn.close()

    if cache is not None:
        cache[cod_empresa] = mapa
    return mapa


def expr_filial(cod_empresa, coluna="cod_filial", cur=None):
    """Expressão SQL da filial já agrupada. Sem agrupamento, a própria coluna.

    Os números vêm do banco (inteiros), então podem ir no texto do SQL."""
    mapa = mapa_agrupamento(cod_empresa, cur)
    if not mapa:
        return coluna
    casos = " ".join(f"WHEN {int(o)} THEN {int(d)}" for o, d in sorted(mapa.items()))
    return f"(CASE {coluna} {casos} ELSE {coluna} END)"


def filial_agrupada(cod_empresa, cod_filial, cur=None):
    if cod_filial is None:
        return None
    return mapa_agrupamento(cod_empresa, cur).get(int(cod_filial), int(cod_filial))


def agrupar_lista_filiais(cod_empresa, filiais, cur=None, campo_nome="nome_filial"):
    """Tira as filiais absorvidas e renomeia o destino ("LO + LO GNV").

    Devolve dicts novos (não mexe nos do cursor)."""
    mapa = mapa_agrupamento(cod_empresa, cur)
    if not mapa:
        return list(filiais)

    nomes = {int(f["cod_filial"]): f.get(campo_nome) for f in filiais}
    membros = {}
    for origem, destino in sorted(mapa.items()):
        membros.setdefault(destino, []).append(origem)

    saida = []
    for f in filiais:
        cod = int(f["cod_filial"])
        if cod in mapa:
            continue
        novo = dict(f)
        if cod in membros:
            partes = [nomes.get(cod) or str(cod)] + [
                nomes.get(o) or str(o) for o in membros[cod]
            ]
            novo[campo_nome] = " + ".join(partes)
        saida.append(novo)
    return saida
