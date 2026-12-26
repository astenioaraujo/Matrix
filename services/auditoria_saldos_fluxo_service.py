"""
Auditar Saldos: o saldo do sistema contra o fluxo de caixa importado.

O saldo do WebPostos no fluxo não é o real (parte de um saldo inicial antigo),
então o que se compara é a variação: de um dia útil para o outro, o saldo do
sistema da filial tem que andar o mesmo que a soma dos lançamentos do fluxo.
O fluxo não diz o banco: a comparação é por filial, com todas as contas.
Nada é gravado.
"""
from collections import defaultdict
from datetime import timedelta
from decimal import Decimal

ZERO = Decimal("0")

SEM_SALDO = "Sem saldo lançado"
SISTEMA_INCOMPLETO = "Saldo do sistema incompleto"
SEM_FLUXO = "Fluxo de caixa não importado até o dia"


def _saldos(cur, cod_empresa, filiais, datas):
    """{(data, filial): (saldo do sistema, incompleto)} — incompleto quando
    alguma conta tem saldo no banco e zero no sistema."""
    cur.execute("""
        SELECT s.data, s.cod_filial,
               SUM(COALESCE(s.saldo_sistema, 0)) AS sistema,
               BOOL_OR(COALESCE(s.saldo_banco, 0) <> 0 AND COALESCE(s.saldo_sistema, 0) = 0) AS incompleto
        FROM saldos_bancarios s
        JOIN contas_bancarias c
          ON c.id_conta_bancaria = s.id_conta_bancaria
         AND c.cod_empresa = s.cod_empresa
         AND c.ativo = TRUE
        WHERE s.cod_empresa = %s AND s.cod_filial = ANY(%s) AND s.data = ANY(%s)
        GROUP BY s.data, s.cod_filial
        HAVING BOOL_OR(COALESCE(s.saldo_banco, 0) <> 0 OR COALESCE(s.saldo_sistema, 0) <> 0)
    """, (cod_empresa, filiais, datas))
    return {(r["data"], int(r["cod_filial"])): (r["sistema"], r["incompleto"]) for r in cur.fetchall()}


def _fluxo(cur, cod_empresa, filiais, inicio, fim):
    """Movimento por (data, filial) e o dia da importação por (filial, ano, mês)."""
    cur.execute("""
        SELECT data, cod_filial, SUM(valor) AS valor
        FROM lancamentos_detalhamento
        WHERE cod_empresa = %s AND cod_filial = ANY(%s) AND data BETWEEN %s AND %s
        GROUP BY data, cod_filial
    """, (cod_empresa, filiais, inicio, fim))
    movimento = {(r["data"], int(r["cod_filial"])): r["valor"] for r in cur.fetchall()}

    # criado_em é gravado em UTC
    cur.execute("""
        SELECT cod_filial, ano, mes, (MAX(criado_em) - INTERVAL '3 hours')::date AS importado_em
        FROM lancamentos_detalhamento
        WHERE cod_empresa = %s AND cod_filial = ANY(%s)
          AND make_date(ano, mes, 1) BETWEEN %s AND %s
        GROUP BY cod_filial, ano, mes
    """, (cod_empresa, filiais, inicio.replace(day=1), fim))
    importado = {(int(r["cod_filial"]), r["ano"], r["mes"]): r["importado_em"] for r in cur.fetchall()}
    return movimento, importado


def comparar_com_fluxo(cur, cod_empresa, filiais, dias, anterior, seguinte):
    """{dia: [linha por filial]}.

    `filiais`: {cod_filial: nome}; `anterior`/`seguinte`: funções que dão o dia
    útil vizinho. O fluxo só vale para um dia se foi importado do dia útil
    seguinte em diante: importado no próprio dia, ainda faltam lançamentos.
    """
    if not dias or not filiais:
        return {}

    codigos = list(filiais)
    anteriores = {d: anterior(d) for d in dias}
    inicio = min(anteriores.values()) + timedelta(days=1)
    saldos = _saldos(cur, cod_empresa, codigos, sorted({*dias, *anteriores.values()}))
    movimento, importado = _fluxo(cur, cod_empresa, codigos, inicio, max(dias))

    resultado = defaultdict(list)
    for dia in dias:
        ontem = anteriores[dia]
        # sábado, domingo e feriado entram no dia útil que os segue
        datas = [ontem + timedelta(days=n) for n in range(1, (dia - ontem).days + 1)]
        exigido = {(d.year, d.month): seguinte(d) for d in datas}

        for cod, nome in filiais.items():
            hoje, antes = saldos.get((dia, cod)), saldos.get((ontem, cod))
            linha = {"cod_filial": cod, "nome_filial": nome, "variacao": None,
                     "fluxo": None, "diferenca": None, "motivo": None}

            tem_fluxo = all(
                (importado.get((cod, ano, mes)) or limite - timedelta(days=1)) >= limite
                for (ano, mes), limite in exigido.items()
            )
            if tem_fluxo:
                linha["fluxo"] = sum((movimento.get((d, cod), ZERO) for d in datas), ZERO)
            if hoje and antes:
                linha["variacao"] = hoje[0] - antes[0]

            if not hoje or not antes:
                linha["motivo"] = SEM_SALDO
            elif hoje[1] or antes[1]:
                linha["motivo"] = SISTEMA_INCOMPLETO
            elif not tem_fluxo:
                linha["motivo"] = SEM_FLUXO
            else:
                linha["diferenca"] = linha["variacao"] - linha["fluxo"]
            resultado[dia].append(linha)
    return dict(resultado)


def resumir_dia(linhas):
    """Resumo do dia para a grade, com as filiais em ordem de atenção: as que
    têm diferença (da maior para a menor), as que não dá para comparar, as que
    batem."""
    comparadas = [l for l in linhas if l["motivo"] is None]
    diferentes = [l for l in comparadas if l["diferenca"]]

    def ordem(l):
        if l["motivo"]:
            return (1, 0)
        return (0, -abs(l["diferenca"])) if l["diferenca"] else (2, 0)

    return {
        "situacao": "vazio" if not comparadas else "difere" if diferentes else "bate",
        "comparadas": len(comparadas),
        "diferentes": len(diferentes),
        "diferenca": sum((l["diferenca"] for l in comparadas), ZERO),
        "filiais": sorted(linhas, key=ordem),
    }
