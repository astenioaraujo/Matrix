"""Mês de caixa de Faltas de Caixa: onde cada mês termina, por empresa.

`caixas_faltas_periodos` só tem linha para o mês cujo fim foi mudado; sem
linha, o mês termina no dia DIA_FIM_PADRAO. O início não é gravado: é sempre o
dia seguinte ao fim do mês anterior, então mudar um mês reorganiza o vizinho.
"""

from datetime import date, timedelta

DIA_FIM_PADRAO = 25
# O fim de um mês fica entre este dia do mês e a véspera dele no mês seguinte:
# com isso os fins são sempre crescentes e dois meses nunca se cruzam.
DIA_FIM_MINIMO = 10


def somar_mes(ano, mes, delta):
    indice = ano * 12 + (mes - 1) + delta
    return indice // 12, indice % 12 + 1


def limites_fim(ano, mes):
    prox_ano, prox_mes = somar_mes(ano, mes, 1)
    return (date(ano, mes, DIA_FIM_MINIMO),
            date(prox_ano, prox_mes, DIA_FIM_MINIMO) - timedelta(days=1))


def _fins_gravados(cur, cod_empresa, ano_ini, ano_fim):
    cur.execute("""
        SELECT ano, mes, data_fim FROM caixas_faltas_periodos
         WHERE cod_empresa = %s AND ano BETWEEN %s AND %s
    """, (cod_empresa, ano_ini, ano_fim))
    return {(l["ano"], l["mes"]): l["data_fim"] for l in cur.fetchall()}


def _periodo(fins, ano, mes):
    def fim(a, m):
        return fins.get((a, m)) or date(a, m, DIA_FIM_PADRAO)
    return fim(*somar_mes(ano, mes, -1)) + timedelta(days=1), fim(ano, mes)


def periodo_do_mes(cur, cod_empresa, ano, mes):
    """(primeiro dia, último dia) do mês de caixa."""
    return _periodo(_fins_gravados(cur, cod_empresa, ano - 1, ano), ano, mes)


def periodos_do_ano(cur, cod_empresa, ano):
    fins = _fins_gravados(cur, cod_empresa, ano - 1, ano)
    linhas = []
    for mes in range(1, 13):
        inicio, fim = _periodo(fins, ano, mes)
        minimo, maximo = limites_fim(ano, mes)
        linhas.append({
            "mes": mes, "inicio": inicio, "fim": fim,
            "padrao": date(ano, mes, DIA_FIM_PADRAO),
            "minimo": minimo, "maximo": maximo,
            "dias": (fim - inicio).days + 1,
        })
    return linhas


def mes_de_caixa_da_data(cur, cod_empresa, data):
    """(ano, mês) de caixa a que a data pertence."""
    fins = _fins_gravados(cur, cod_empresa, data.year - 2, data.year + 1)
    for delta in (-1, 0, 1):
        ano, mes = somar_mes(data.year, data.month, delta)
        inicio, fim = _periodo(fins, ano, mes)
        if inicio <= data <= fim:
            return ano, mes
    return data.year, data.month


def gravar_fins(cur, cod_empresa, ano, fins, id_usuario, nome_usuario):
    """Grava {mês: data final}. Data igual ao padrão apaga a linha. Uma data
    fora do limite levanta ValueError antes de gravar qualquer coisa."""
    for mes, fim in fins.items():
        minimo, maximo = limites_fim(ano, mes)
        if not minimo <= fim <= maximo:
            raise ValueError(
                f"O fim de {mes:02d}/{ano} precisa ficar entre "
                f"{minimo.strftime('%d/%m/%Y')} e {maximo.strftime('%d/%m/%Y')}. "
                "Nada foi gravado."
            )

    for mes, fim in fins.items():
        if fim == date(ano, mes, DIA_FIM_PADRAO):
            cur.execute("""
                DELETE FROM caixas_faltas_periodos
                 WHERE cod_empresa = %s AND ano = %s AND mes = %s
            """, (cod_empresa, ano, mes))
        else:
            cur.execute("""
                INSERT INTO caixas_faltas_periodos
                    (cod_empresa, ano, mes, data_fim, id_usuario, nome_usuario)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (cod_empresa, ano, mes) DO UPDATE
                   SET data_fim = EXCLUDED.data_fim,
                       id_usuario = EXCLUDED.id_usuario,
                       nome_usuario = EXCLUDED.nome_usuario,
                       atualizado_em = now()
                 WHERE caixas_faltas_periodos.data_fim <> EXCLUDED.data_fim
            """, (cod_empresa, ano, mes, fim, id_usuario, nome_usuario))
