"""O que cada empresa vende: combustíveis, eletropostos, moda.

Colunas `opera_*` de `vendas_parametros`, sem tela (muda-se no banco). Decide
quais portas do menu de Vendas existem na empresa — inclusive para o
superusuário, como a trava do PDV. Empresa sem linha tem todas.
"""
from flask import g

from db import get_connection

RAMOS_VENDAS = ("combustiveis", "eletropostos", "moda")


def ramos_da_empresa(cod_empresa):
    """{ramo: bool}, uma consulta por requisição."""
    cod_empresa = str(cod_empresa or "").strip()
    cache = getattr(g, "_ramos_vendas", None)
    if cache and cache[0] == cod_empresa:
        return cache[1]

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT opera_combustiveis, opera_eletropostos, opera_moda
            FROM vendas_parametros
            WHERE cod_empresa = %s
        """, (cod_empresa,))
        linha = cur.fetchone()
    finally:
        cur.close()
        conn.close()

    ramos = dict(zip(RAMOS_VENDAS, linha or (True,) * len(RAMOS_VENDAS)))
    g._ramos_vendas = (cod_empresa, ramos)
    return ramos


def ramo_do_endereco(caminho):
    """Ramo de uma tela de /vendas; o que não é dos outros é combustíveis."""
    partes = caminho.strip("/").split("/")
    trecho = partes[1] if len(partes) > 1 else ""
    return trecho if trecho in ("eletropostos", "moda") else "combustiveis"
