"""Observações do painel de Vendas Sintéticas: margens estranhas do mês.

Rodam no fim da importação de vendas diárias e ficam gravadas em
`vendas_observacoes`; a tela só lê. Uma mensagem por posto × combustível,
juntando os motivos. Cada posto se compara com a **mediana da rede** (a média
seria puxada pelo próprio posto errado) e com ele mesmo no mês.

Venda extra fica fora: é negócio avulso, com preço próprio.
"""
from collections import defaultdict
from datetime import date
from statistics import median

from psycopg2.extras import RealDictCursor

from services.vendas_produtos import FILTRO_SQL_COMBUSTIVEL, cod_produto_das_vendas

FATOR_MARGEM_BAIXA = 0.5    # abaixo de metade da referência
FATOR_MARGEM_ALTA = 2.0     # acima do dobro da rede: custo provavelmente errado
DESVIO_COMPRA = 0.10        # compra 10% fora da rede no último dia
MIN_POSTOS_REDE = 3         # com menos que isso não há rede para comparar
MIN_LITROS_MES = 500
MIN_LITROS_DIA = 100


def _br(valor):
    return f"{valor:.2f}".replace(".", ",")


def _unitarios(acc):
    qtd, valor, margem, custo = acc
    return {"qtd": qtd, "venda": valor / qtd, "mun": margem / qtd, "compra": custo / qtd}


def analisar_mes(cur, cod_empresa, ano, mes):
    """Lista de observações do mês, da mais grave para a menos."""
    inicio = date(ano, mes, 1)
    fim = date(ano + 1, 1, 1) if mes == 12 else date(ano, mes + 1, 1)

    cur.execute("SELECT cod_produto, descricao FROM combustiveis WHERE cod_empresa = %s",
                (cod_empresa,))
    nomes = {str(r["cod_produto"]).strip(): r["descricao"] for r in cur.fetchall()}
    nomes.setdefault("GN", "Gás Natural")

    cur.execute("SELECT cod_filial, nome_filial FROM filiais WHERE cod_empresa = %s",
                (cod_empresa,))
    postos = {int(r["cod_filial"]): r["nome_filial"] for r in cur.fetchall()}

    cur.execute(f"""
        SELECT cod_filial, data, descricao,
               SUM(COALESCE(quantidade, 0)) AS quantidade,
               SUM(COALESCE(valor, 0)) AS valor,
               SUM(COALESCE(margem_bruta, 0)) AS margem_bruta,
               SUM(COALESCE(custo, 0) * COALESCE(quantidade, 0)) AS custo
        FROM vendas_diarias
        WHERE cod_empresa = %s AND data >= %s AND data < %s
          AND NOT venda_extra
          {FILTRO_SQL_COMBUSTIVEL}
        GROUP BY cod_filial, data, descricao
    """, (cod_empresa, inicio, fim))

    no_mes = defaultdict(lambda: [0.0] * 4)
    no_dia = defaultdict(lambda: [0.0] * 4)
    ultimo_dia = None
    for r in cur.fetchall():
        cod = cod_produto_das_vendas(r["descricao"])
        if cod not in nomes:
            continue
        filial, dia = int(r["cod_filial"]), r["data"]
        ultimo_dia = max(ultimo_dia or dia, dia)
        valores = [float(r[c] or 0) for c in ("quantidade", "valor", "margem_bruta", "custo")]
        for acc in (no_mes[(cod, filial)], no_dia[(cod, filial, dia)]):
            for i, v in enumerate(valores):
                acc[i] += v

    meses = {k: _unitarios(a) for k, a in no_mes.items() if a[0] > 0}
    dias = {k: _unitarios(a) for k, a in no_dia.items() if a[0] > 0}

    def rede(itens, cod, campo):
        valores = [u[campo] for k, u in itens.items() if k[0] == cod]
        return median(valores) if len(valores) >= MIN_POSTOS_REDE else None

    dias_ultimo = {k: u for k, u in dias.items() if k[2] == ultimo_dia}

    observacoes = []
    for (cod, filial), u in meses.items():
        motivos = []
        grave = False
        mun_rede = rede(meses, cod, "mun")

        if u["qtd"] >= MIN_LITROS_MES and mun_rede and mun_rede > 0:
            if u["mun"] < mun_rede * FATOR_MARGEM_BAIXA:
                motivos.append(f"margem do mês muito baixa, {_br(u['mun'])} (rede {_br(mun_rede)})")
            elif u["mun"] > mun_rede * FATOR_MARGEM_ALTA:
                motivos.append(f"margem do mês muito alta, {_br(u['mun'])} (rede {_br(mun_rede)}): "
                               "conferir o custo")

        negativos = sorted(k[2] for k, d in dias.items()
                           if k[:2] == (cod, filial) and round(d["mun"], 2) < 0)
        if negativos:
            grave = True
            lista = ", ".join(d.strftime("%d/%m") for d in negativos[:3])
            if len(negativos) > 3:
                lista += f" e mais {len(negativos) - 3} dia(s)"
            motivos.append(f"vendeu abaixo do custo em {lista}")

        ult = dias_ultimo.get((cod, filial, ultimo_dia))
        if ult and ult["qtd"] >= MIN_LITROS_DIA:
            dia_txt = ultimo_dia.strftime("%d/%m")
            caiu = (u["mun"] > 0 and ult["mun"] < u["mun"] * FATOR_MARGEM_BAIXA)
            if caiu:
                motivos.append(f"em {dia_txt} a margem caiu para {_br(ult['mun'])} (no mês, "
                               f"{_br(u['mun'])}): compra {_br(ult['compra'])}, "
                               f"venda {_br(ult['venda'])}")
            compra_rede = rede(dias_ultimo, cod, "compra")
            if compra_rede:
                desvio = ult["compra"] / compra_rede - 1
                if abs(desvio) > DESVIO_COMPRA:
                    motivos.append(f"preço de compra em {dia_txt}, {_br(ult['compra'])}, "
                                   f"{'acima' if desvio > 0 else 'abaixo'} da rede "
                                   f"({_br(compra_rede)})")

        if motivos:
            observacoes.append({
                "cod_filial": filial,
                "produto": nomes[cod],
                "gravidade": "ALTA" if grave else "MEDIA",
                "mensagem": f"{filial} – {postos.get(filial, '')} · {nomes[cod]}: "
                            + "; ".join(motivos) + ".",
                "_chave": (not grave, u["mun"] / mun_rede if mun_rede else 1, filial),
            })

    observacoes.sort(key=lambda o: o["_chave"])
    return observacoes


def gravar_observacoes_periodo(conn, cod_empresa, data_ini, data_fim):
    """Reescreve as observações de cada mês do período, numa transação."""
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        # duas importações ao mesmo tempo apagariam a mesma lista e ambas inseririam
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))",
                    (f"vendas_observacoes:{cod_empresa}",))
        ano, mes = data_ini.year, data_ini.month
        while (ano, mes) <= (data_fim.year, data_fim.month):
            observacoes = analisar_mes(cur, cod_empresa, ano, mes)
            cur.execute("DELETE FROM vendas_observacoes "
                        "WHERE cod_empresa = %s AND ano = %s AND mes = %s",
                        (cod_empresa, ano, mes))
            for i, o in enumerate(observacoes, 1):
                cur.execute("""
                    INSERT INTO vendas_observacoes
                        (cod_empresa, ano, mes, cod_filial, produto, gravidade, mensagem, ordem)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (cod_empresa, ano, mes, o["cod_filial"], o["produto"],
                      o["gravidade"], o["mensagem"], i * 10))
            ano, mes = (ano + 1, 1) if mes == 12 else (ano, mes + 1)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


def observacoes_do_mes(cur, cod_empresa, ano, mes):
    cur.execute("""
        SELECT gravidade, mensagem
        FROM vendas_observacoes
        WHERE cod_empresa = %s AND ano = %s AND mes = %s
        ORDER BY ordem, id_observacao
    """, (cod_empresa, ano, mes))
    return cur.fetchall()
