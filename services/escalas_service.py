"""
Geração da grade mensal de Escalas de Trabalho (RH).

Cada funcionário da escala (escalas_funcionarios) tem um tipo (5X2 ou
12X36) e, a partir dele e do calendário do mês, geramos uma célula por dia
(escalas_dias) com o turno em texto, no mesmo formato das planilhas que o
pessoal dos postos já usa ("07 AS 10 E 11 AS 19") ou "FOLGA".

5X2 / 6X1: folga nos dias da semana listados em dias_folga_fixa (6X1 é só
um dia na lista em vez de dois); trabalha nos demais dias em que
dias_aplicaveis bate com o dia da semana.

Vigência (opcional, qualquer tipo): quando vigencia_inicio/vigencia_fim
estão preenchidos, a linha só vale nesse intervalo de datas — permite a
mesma pessoa trocar de regra no meio do mês (ex.: 6X1 até dia 15, 5X2 a
partir do dia 16), repetindo o nome em duas linhas.

Troca periódica de folga (5X2, opcional): quando excecao_intervalo_semanas
e excecao_data_referencia estão preenchidos, a cada N semanas (contadas a
partir da semana de excecao_data_referencia) a folga daquela semana passa
a ser excecao_dias_folga em vez de dias_folga_fixa — caso real: folga
SEG,TER normalmente, mas a cada 3 semanas a folga é DOM,SEG.

12X36: a equipe (equipe_revezamento) se reveza dia a dia a partir de
data_ancora_equipe_a (a data em que a Equipe A trabalha). Dias de
diferença par -> Equipe A; ímpar -> Equipe B. Quem não é da equipe do dia
fica de folga.
"""
from calendar import monthrange
from datetime import date, timedelta

# date.weekday(): 0=segunda ... 6=domingo
DIA_SEMANA_ABREV = {0: "SEG", 1: "TER", 2: "QUA", 3: "QUI", 4: "SEX", 5: "SAB", 6: "DOM"}


def _formatar_hora(valor):
    """datetime.time -> 'HH' (sem minutos quando em ponto) ou 'HH:MM'."""
    if valor is None:
        return ""
    if valor.minute == 0:
        return f"{valor.hour:02d}"
    return f"{valor.hour:02d}:{valor.minute:02d}"


def montar_turno_texto(turno_inicio, turno_fim, intervalo_inicio, intervalo_fim):
    inicio = _formatar_hora(turno_inicio)
    fim = _formatar_hora(turno_fim)
    if intervalo_inicio and intervalo_fim:
        return (
            f"{inicio} AS {_formatar_hora(intervalo_inicio)} E "
            f"{_formatar_hora(intervalo_fim)} AS {fim}"
        )
    return f"{inicio} AS {fim}"


def _dias_do_mes(mes, ano):
    qtd_dias = monthrange(ano, mes)[1]
    return [date(ano, mes, d) for d in range(1, qtd_dias + 1)]


def _lista_dias(texto):
    if not texto:
        return set()
    return {p.strip().upper() for p in texto.split(",") if p.strip()}


def _inicio_da_semana(dia):
    """Segunda-feira da semana que contém `dia`."""
    return dia - timedelta(days=dia.weekday())


def _dias_folga_da_semana(func, dia):
    """Dias de folga válidos na semana de `dia`, já considerando a troca
    periódica (ex.: folga SEG,TER, mas DOM,SEG a cada 3 semanas)."""
    intervalo = func.get("excecao_intervalo_semanas")
    referencia = func.get("excecao_data_referencia")
    excecao_dias = func.get("excecao_dias_folga")

    if intervalo and referencia and excecao_dias:
        semanas_de_diferenca = (_inicio_da_semana(dia) - _inicio_da_semana(referencia)).days // 7
        # só conta pra frente a partir da referência — sem isso, a conta de
        # semanas também "acerta" múltiplos exatos de N semanas ANTES da
        # referência, abrindo uma exceção numa semana que na prática nunca
        # devia ter chegado lá (regime ainda nem tinha começado).
        if semanas_de_diferenca >= 0 and semanas_de_diferenca % intervalo == 0:
            return _lista_dias(excecao_dias)

    return _lista_dias(func.get("dias_folga_fixa"))


def gerar_grade(funcionarios, mes, ano):
    """
    funcionarios: lista de dicts com as colunas de escalas_funcionarios
    (id, nome, tipo_escala, dias_aplicaveis, turno_inicio, turno_fim,
    intervalo_inicio, intervalo_fim, dias_folga_fixa, equipe_revezamento,
    data_ancora_equipe_a).

    Retorna lista de dicts prontos para INSERT em escalas_dias:
    {id_escala_funcionario, data, folga, turno_texto}.
    """
    linhas = []

    for func in funcionarios:
        dias_aplicaveis = _lista_dias(func["dias_aplicaveis"])
        aplica_todos = not dias_aplicaveis or "TODOS" in dias_aplicaveis
        vigencia_inicio = func.get("vigencia_inicio")
        vigencia_fim = func.get("vigencia_fim")

        for dia in _dias_do_mes(mes, ano):
            if vigencia_inicio and dia < vigencia_inicio:
                continue
            if vigencia_fim and dia > vigencia_fim:
                continue

            dia_semana = DIA_SEMANA_ABREV[dia.weekday()]
            aplica_este_dia = aplica_todos or dia_semana in dias_aplicaveis

            if not aplica_este_dia:
                continue

            if func["tipo_escala"] in ("5X2", "6X1"):
                folga_dias = _dias_folga_da_semana(func, dia)
                de_folga = dia_semana in folga_dias
            else:  # 12X36
                ancora = func.get("data_ancora_equipe_a")
                if ancora is None:
                    # sem âncora definida: não dá para saber a equipe do
                    # dia — marca de folga em vez de arriscar um palpite.
                    de_folga = True
                else:
                    diferenca_dias = (dia - ancora).days
                    equipe_do_dia = "A" if diferenca_dias % 2 == 0 else "B"
                    de_folga = (func.get("equipe_revezamento") or "").strip().upper() != equipe_do_dia

            if de_folga:
                linhas.append({
                    "id_escala_funcionario": func["id"],
                    "data": dia,
                    "folga": True,
                    "turno_texto": None,
                })
            else:
                turno_texto = montar_turno_texto(
                    func["turno_inicio"], func["turno_fim"],
                    func.get("intervalo_inicio"), func.get("intervalo_fim"),
                )
                linhas.append({
                    "id_escala_funcionario": func["id"],
                    "data": dia,
                    "folga": False,
                    "turno_texto": turno_texto,
                })

    return linhas
