"""Ciclos de aferição e de drenagem: do dia parametrizado até a véspera do próximo ciclo."""
from calendar import monthrange
from datetime import date, timedelta

DIAS_SEMANA_AFERICAO = [
    (0, "Segunda-feira"),
    (1, "Terça-feira"),
    (2, "Quarta-feira"),
    (3, "Quinta-feira"),
    (4, "Sexta-feira"),
]

FREQUENCIAS_AFERICAO = [
    ("SEMANAL", "Toda semana"),
    ("DUAS_SEMANAS", "A cada 2 semanas"),
    ("TRES_SEMANAS", "A cada 3 semanas"),
    ("MENSAL", "Todo mês"),
]

SEMANAS_POR_FREQUENCIA = {"SEMANAL": 1, "DUAS_SEMANAS": 2, "TRES_SEMANAS": 3}


def _primeiro_dia_semana_do_mes(ano, mes, dia_semana):
    primeiro = date(ano, mes, 1)
    return primeiro + timedelta(days=(dia_semana - primeiro.weekday()) % 7)


def ciclos_que_comecam_no_mes(ano, mes, dia_semana, frequencia, data_referencia=None):
    """Lista de (inicio, fim) dos ciclos que começam no mês; o fim é a véspera do próximo.

    O ciclo pertence ao mês em que começa, mesmo terminando no mês seguinte.
    """
    if frequencia == "MENSAL":
        inicio = _primeiro_dia_semana_do_mes(ano, mes, dia_semana)
        ano_seg, mes_seg = (ano + 1, 1) if mes == 12 else (ano, mes + 1)
        proximo = _primeiro_dia_semana_do_mes(ano_seg, mes_seg, dia_semana)
        return [(inicio, proximo - timedelta(days=1))]

    semanas = SEMANAS_POR_FREQUENCIA[frequencia]
    passo = semanas * 7
    inicio = _primeiro_dia_semana_do_mes(ano, mes, dia_semana)

    # Em 2 ou 3 semanas, a referência é que diz qual semana é a do ciclo.
    if semanas > 1:
        inicio += timedelta(days=(data_referencia - inicio).days % passo)

    ultimo_dia = date(ano, mes, monthrange(ano, mes)[1])
    ciclos = []
    while inicio <= ultimo_dia:
        ciclos.append((inicio, inicio + timedelta(days=passo - 1)))
        inicio += timedelta(days=passo)
    return ciclos


# O mesmo controle por ciclo serve a mais de um evento (10/11/2026: Drenagem
# de Tanques ganhou o aviso das Aferições). Cada tipo diz de onde vêm os
# parâmetros, os eventos e quais postos são cobrados. Os nomes de tabela e
# coluna entram no SQL por f-string — vêm só daqui, nunca da requisição.
TIPOS_CICLO = {
    "afericao": {
        "tabela_parametros": "afericoes_parametros",
        "tabela": "afericoes",
        "coluna_data": "data_afericao",
        # Mesmo universo do aviso de Medições: filial ativa e com tanque.
        "filtro_tanque": "",
    },
    "drenagem": {
        "tabela_parametros": "drenagens_parametros",
        "tabela": "drenagens",
        "coluna_data": "data_drenagem",
        # Só posto com tanque de diesel drena.
        "filtro_tanque": """
              AND EXISTS (
                SELECT 1 FROM combustiveis c
                WHERE c.cod_empresa = ct.cod_empresa
                  AND c.cod_produto = ct.cod_produto
                  AND (c.descricao ILIKE '%%diesel%%' OR c.descricao ILIKE '%%s10%%'
                       OR c.descricao ILIKE '%%s500%%')
              )""",
    },
}


def parametros_ciclo(cur, cod_empresa, tipo):
    """Parâmetros da empresa para o tipo, ou None. O cursor precisa ser RealDictCursor."""
    cfg = TIPOS_CICLO[tipo]
    cur.execute(
        f"""
        SELECT dia_semana, frequencia, data_referencia
        FROM {cfg["tabela_parametros"]}
        WHERE cod_empresa = %s
        """,
        (cod_empresa,),
    )
    return cur.fetchone()


def parametros_afericao(cur, cod_empresa):
    return parametros_ciclo(cur, cod_empresa, "afericao")


def ciclo_de(data, parametros):
    """(inicio, fim) do ciclo que contém a data."""
    for ano, mes in ((data.year, data.month), ((data.year - 1, 12) if data.month == 1 else (data.year, data.month - 1))):
        for inicio, fim in ciclos_que_comecam_no_mes(
            ano, mes, parametros["dia_semana"], parametros["frequencia"], parametros["data_referencia"],
        ):
            if inicio <= data <= fim:
                return inicio, fim
    return None


def _filiais_aplicaveis(cur, cod_empresa, filiais_consulta, cfg):
    """Filiais ativas e com tanque (recortadas pelo filtro do tipo), cobradas pelo ciclo."""
    cur.execute(
        f"""
        SELECT f.cod_filial, f.nome_filial
        FROM filiais f
        WHERE f.cod_empresa = %s
          AND f.cod_filial = ANY(%s)
          AND f.ativo = TRUE
          AND EXISTS (
            SELECT 1
            FROM capacidade_tanques ct
            WHERE ct.cod_empresa = f.cod_empresa
              AND ct.cod_filial = f.cod_filial
              AND COALESCE(ct.capacidade_tanque, 0) > 0
              {cfg["filtro_tanque"]}
          )
        ORDER BY f.cod_filial
        """,
        (cod_empresa, filiais_consulta),
    )
    return cur.fetchall() or []


def _ciclos_do_mes_com_evento(cur, cod_empresa, ano, mes, parametros, hoje, tabela, coluna):
    """(primeira data do tipo, ciclos já começados e que podem ter evento) ou (None, [])."""
    cur.execute(
        f"SELECT MIN({coluna}) AS primeira FROM {tabela} WHERE cod_empresa = %s",
        (cod_empresa,),
    )
    primeira = cur.fetchone()["primeira"]
    if not primeira:
        return None, []

    ciclos = [
        (inicio, fim)
        for inicio, fim in ciclos_que_comecam_no_mes(
            ano, mes, parametros["dia_semana"], parametros["frequencia"],
            parametros["data_referencia"],
        )
        if inicio <= hoje and fim >= primeira
    ]
    return primeira, ciclos


def _primeira_data(cur, cod_empresa, tabela, coluna):
    cur.execute(f"SELECT MIN({coluna}) AS primeira FROM {tabela} WHERE cod_empresa = %s", (cod_empresa,))
    return cur.fetchone()["primeira"]


def _ciclos_do_ano(ano, parametros, hoje, primeira):
    """(inicio, fim) de todo ciclo do ano que já começou e vale a pena contar
    (fim >= primeira aferição da empresa), em ordem cronológica (jan → dez).

    Base da numeração de ciclos (1, 2, 3... reinicia a cada ano): o ciclo
    pertence ao ano em que começa, mesmo terminando no ano seguinte.
    """
    ciclos = []
    for mes in range(1, 13):
        ciclos.extend(
            (inicio, fim)
            for inicio, fim in ciclos_que_comecam_no_mes(
                ano, mes, parametros["dia_semana"], parametros["frequencia"], parametros["data_referencia"],
            )
            if inicio <= hoje and fim >= primeira
        )
    return ciclos


def numero_do_ciclo(cur, cod_empresa, inicio, parametros, hoje):
    """Posição (1, 2, 3…) do ciclo que começa em `inicio` dentro do ano dele
    — reinicia em 1 a cada ano novo. None se a empresa ainda não tem
    aferição, ou o ciclo é anterior à primeira."""
    cfg = TIPOS_CICLO["afericao"]
    primeira = _primeira_data(cur, cod_empresa, cfg["tabela"], cfg["coluna_data"])
    if not primeira:
        return None

    for i, (ini, _fim) in enumerate(_ciclos_do_ano(inicio.year, parametros, hoje, primeira)):
        if ini == inicio:
            return i + 1
    return None


def numeros_dos_ciclos(cur, cod_empresa, inicios, parametros, hoje):
    """{inicio: numero} de vários ciclos de uma vez (podem ser de anos
    diferentes) — mesma regra de numero_do_ciclo, mas buscando a primeira
    aferição só uma vez. Pro seletor de ciclo de Informar Aferições."""
    cfg = TIPOS_CICLO["afericao"]
    primeira = _primeira_data(cur, cod_empresa, cfg["tabela"], cfg["coluna_data"])
    if not primeira:
        return {}

    numeros = {}
    for ano in {inicio.year for inicio in inicios}:
        for i, (ini, _fim) in enumerate(_ciclos_do_ano(ano, parametros, hoje, primeira)):
            numeros[ini] = i + 1
    return numeros


def faltas_por_ciclo(cur, cod_empresa, ano, mes, filiais_consulta, parametros, hoje, tipo="afericao"):
    """Filiais sem o evento em cada ciclo já começado do mês, mais recente primeiro.

    Só cobra a partir do primeiro evento da empresa: antes dele não havia
    o processo, e todo o histórico viraria falta.
    """
    cfg = TIPOS_CICLO[tipo]
    tabela, coluna = cfg["tabela"], cfg["coluna_data"]

    _primeira, ciclos = _ciclos_do_mes_com_evento(cur, cod_empresa, ano, mes, parametros, hoje, tabela, coluna)
    if not ciclos:
        return []

    filiais = _filiais_aplicaveis(cur, cod_empresa, filiais_consulta, cfg)

    cur.execute(
        f"""
        SELECT DISTINCT cod_filial, {coluna} AS data_evento
        FROM {tabela}
        WHERE cod_empresa = %s
          AND {coluna} BETWEEN %s AND %s
        """,
        (cod_empresa, ciclos[0][0], ciclos[-1][1]),
    )
    eventos = cur.fetchall() or []

    faltas = []
    for inicio, fim in reversed(ciclos):
        feitas = {e["cod_filial"] for e in eventos if inicio <= e["data_evento"] <= fim}
        pendentes = [f for f in filiais if f["cod_filial"] not in feitas]
        if pendentes:
            faltas.append({"inicio": inicio, "fim": fim, "filiais": pendentes})
    return faltas


def _resumo_de_ciclos(cur, cod_empresa, ciclos, filiais_consulta, numeros_por_inicio):
    """Resumo (fizeram/anexo/justificaram/pendentes/fechado) de cada ciclo da
    lista, mais recente primeiro — base de resumo_ciclos e
    resumo_pendentes_todos."""
    cfg = TIPOS_CICLO["afericao"]
    tabela, coluna = cfg["tabela"], cfg["coluna_data"]

    filiais = _filiais_aplicaveis(cur, cod_empresa, filiais_consulta, cfg)
    codigos_filiais = {f["cod_filial"] for f in filiais}

    cur.execute(
        f"""
        SELECT a.cod_filial, a.{coluna} AS data_evento, a.numero_bico,
               EXISTS (
                 SELECT 1 FROM afericoes_arquivos aa WHERE aa.id_afericao = a.id_afericao
               ) AS tem_anexo
        FROM {tabela} a
        WHERE a.cod_empresa = %s
          AND a.{coluna} BETWEEN %s AND %s
        """,
        (cod_empresa, ciclos[0][0], ciclos[-1][1]),
    )
    eventos = cur.fetchall() or []

    cur.execute(
        """
        SELECT cod_filial, ciclo_inicio
        FROM afericoes_justificativas
        WHERE cod_empresa = %s
          AND ciclo_inicio BETWEEN %s AND %s
        """,
        (cod_empresa, ciclos[0][0], ciclos[-1][0]),
    )
    justificativas = cur.fetchall() or []

    # Só conta como feita a filial que aferiu TODOS os bicos do cadastro
    # (bombas_bicos). Filial sem bico cadastrado vale com qualquer aferição.
    bicos_cadastro = _bicos_por_filial(cur, cod_empresa, list(codigos_filiais))
    bicos_justificados = _bicos_justificados(
        cur, cod_empresa, list(codigos_filiais), ciclos[0][0], ciclos[-1][0],
    )

    resultado = []
    for inicio, fim in reversed(ciclos):
        eventos_ciclo = [e for e in eventos if inicio <= e["data_evento"] <= fim]
        filiais_aferiram = {e["cod_filial"] for e in eventos_ciclo} & codigos_filiais
        bicos_aferidos = {}
        for e in eventos_ciclo:
            bicos_aferidos.setdefault(e["cod_filial"], set()).add(numero_do_bico(e["numero_bico"]))
        # Bico justificado (afericoes_justificativas_bicos) conta como
        # cumprido, mas a filial precisa ter aferido ao menos um.
        filiais_feitas = {
            cod for cod in filiais_aferiram
            if bicos_cadastro.get(cod, set())
            <= bicos_aferidos.get(cod, set()) | set(bicos_justificados.get((cod, inicio), {}))
        }
        filiais_parciais = filiais_aferiram - filiais_feitas
        filiais_com_anexo = {e["cod_filial"] for e in eventos_ciclo if e["tem_anexo"]} & codigos_filiais
        filiais_justificaram = {j["cod_filial"] for j in justificativas if j["ciclo_inicio"] == inicio} & codigos_filiais

        # A filial que aferiu só parte dos bicos continua pendente, mesmo que
        # também tenha justificado — a justificativa é para não ter aferido.
        pendentes = [
            dict(f, parcial=f["cod_filial"] in filiais_parciais)
            for f in filiais
            if f["cod_filial"] not in filiais_feitas
            and (f["cod_filial"] in filiais_parciais or f["cod_filial"] not in filiais_justificaram)
        ]

        resultado.append({
            "inicio": inicio,
            "fim": fim,
            "numero": numeros_por_inicio[inicio],
            "total": len(filiais),
            "fizeram": len(filiais_feitas),
            "parciais": len(filiais_parciais),
            "com_anexo": len(filiais_com_anexo),
            "sem_anexo": len(filiais_aferiram - filiais_com_anexo),
            "justificaram": len(filiais_justificaram),
            "pendentes": pendentes,
            "fechado": codigos_filiais <= filiais_feitas,
        })
    return resultado


def resumo_ciclos(cur, cod_empresa, ano, mes, filiais_consulta, parametros, hoje):
    """Ciclos de aferição do mês com o resumo de cada um, mais recente primeiro.

    Diferente de faltas_por_ciclo, aqui a filial que justificou (checkbox
    "Aferição não realizada" em Informar Aferições, tabela
    afericoes_justificativas) sai da lista de pendentes, mas não entra como
    "fez" — um ciclo só fecha com aferição de verdade.
    """
    cfg = TIPOS_CICLO["afericao"]
    tabela, coluna = cfg["tabela"], cfg["coluna_data"]

    primeira = _primeira_data(cur, cod_empresa, tabela, coluna)
    if not primeira:
        return []

    # Número do ciclo (1, 2, 3...) é a posição dele no ano em que começa,
    # reiniciando a cada ano — por isso precisa do ano inteiro, não só do mês
    # pedido, mesmo que só os ciclos desse mês sejam devolvidos.
    ciclos_do_ano = _ciclos_do_ano(ano, parametros, hoje, primeira)
    numeros_por_inicio = {inicio: i + 1 for i, (inicio, _fim) in enumerate(ciclos_do_ano)}

    ciclos = [(inicio, fim) for inicio, fim in ciclos_do_ano if inicio.month == mes]
    if not ciclos:
        return []

    return _resumo_de_ciclos(cur, cod_empresa, ciclos, filiais_consulta, numeros_por_inicio)


def resumo_pendentes_todos(cur, cod_empresa, filiais_consulta, parametros, hoje):
    """Todo ciclo pendente (não fechado) desde a primeira aferição da
    empresa, ignorando filtro de mês/ano, mais recente primeiro — pro
    checkbox "Só pendentes" de Consultar Aferições."""
    cfg = TIPOS_CICLO["afericao"]
    tabela, coluna = cfg["tabela"], cfg["coluna_data"]

    primeira = _primeira_data(cur, cod_empresa, tabela, coluna)
    if not primeira:
        return []

    numeros_por_inicio = {}
    ciclos = []
    for ano in range(primeira.year, hoje.year + 1):
        ciclos_do_ano = _ciclos_do_ano(ano, parametros, hoje, primeira)
        numeros_por_inicio.update({inicio: i + 1 for i, (inicio, _fim) in enumerate(ciclos_do_ano)})
        ciclos.extend(ciclos_do_ano)
    if not ciclos:
        return []

    resumo = _resumo_de_ciclos(cur, cod_empresa, ciclos, filiais_consulta, numeros_por_inicio)
    return [c for c in resumo if not c["fechado"]]


def pendentes_do_ciclo(cur, cod_empresa, inicio, fim, filiais_consulta):
    """Filiais sem aferição nem justificativa num ciclo específico (já
    escolhido, não o mês inteiro) — pro aviso vermelho da tela de detalhe."""
    cfg = TIPOS_CICLO["afericao"]
    tabela, coluna = cfg["tabela"], cfg["coluna_data"]

    filiais = _filiais_aplicaveis(cur, cod_empresa, filiais_consulta, cfg)

    cur.execute(
        f"""
        SELECT DISTINCT cod_filial
        FROM {tabela}
        WHERE cod_empresa = %s AND {coluna} BETWEEN %s AND %s
        """,
        (cod_empresa, inicio, fim),
    )
    feitas = {r["cod_filial"] for r in cur.fetchall() or []}

    cur.execute(
        """
        SELECT cod_filial
        FROM afericoes_justificativas
        WHERE cod_empresa = %s AND ciclo_inicio = %s
        """,
        (cod_empresa, inicio),
    )
    justificaram = {r["cod_filial"] for r in cur.fetchall() or []}

    return [f for f in filiais if f["cod_filial"] not in feitas and f["cod_filial"] not in justificaram]


def ciclos_recentes(parametros, hoje, quantidade=8):
    """Os `quantidade` últimos ciclos já começados, mais recente primeiro.

    Usado no seletor de ciclo de Informar Aferições, pra deixar reportar (ou
    justificar) um ciclo anterior ainda pendente, não só o atual.
    """
    ciclos = []
    ano, mes = hoje.year, hoje.month
    limite_meses = 36  # proteção contra parâmetros que nunca geram ciclo

    while len(ciclos) < quantidade and limite_meses > 0:
        do_mes = [c for c in ciclos_que_comecam_no_mes(
            ano, mes, parametros["dia_semana"], parametros["frequencia"], parametros["data_referencia"],
        ) if c[0] <= hoje]
        ciclos.extend(reversed(do_mes))

        ano, mes = (ano - 1, 12) if mes == 1 else (ano, mes - 1)
        limite_meses -= 1

    return ciclos[:quantidade]


def _bicos_por_filial(cur, cod_empresa, codigos):
    """{cod_filial: {numero_bico, ...}} do cadastro `bombas_bicos`."""
    cur.execute(
        """
        SELECT cod_filial, numero_bico
        FROM bombas_bicos
        WHERE cod_empresa = %s AND cod_filial = ANY(%s)
        """,
        (cod_empresa, codigos or [-1]),
    )
    bicos = {}
    for r in cur.fetchall() or []:
        bicos.setdefault(r["cod_filial"], set()).add(int(r["numero_bico"]))
    return bicos


def _bicos_justificados(cur, cod_empresa, codigos, inicio_de, inicio_ate):
    """{(cod_filial, ciclo_inicio): {numero_bico: justificativa}} de
    `afericoes_justificativas_bicos` — bico que ficou de fora com motivo."""
    cur.execute(
        """
        SELECT cod_filial, ciclo_inicio, numero_bico, justificativa
        FROM afericoes_justificativas_bicos
        WHERE cod_empresa = %s AND cod_filial = ANY(%s)
          AND ciclo_inicio BETWEEN %s AND %s
        """,
        (cod_empresa, codigos or [-1], inicio_de, inicio_ate),
    )
    resultado = {}
    for r in cur.fetchall() or []:
        resultado.setdefault((r["cod_filial"], r["ciclo_inicio"]), {})[r["numero_bico"]] = r["justificativa"]
    return resultado


def numero_do_bico(texto):
    """Número do bico digitado em texto livre na aferição ("Bico 01", "05",
    "7") — os dígitos viram inteiro, para casar com `bombas_bicos.numero_bico`.
    Sem dígito nenhum, None."""
    digitos = "".join(ch for ch in str(texto or "") if ch.isdigit())
    return int(digitos) if digitos else None


def resumo_filiais_do_ciclo(cur, cod_empresa, inicio, fim, filiais_consulta, limite_ml):
    """Uma linha por filial cobrada no ciclo: situação, bicos cadastrados ×
    aferidos (cadastro `bombas_bicos`), bicos que faltaram, aferições fora do
    padrão e a justificativa de "Aferição não realizada". Nada gravado.

    O bico da aferição é texto livre; casa com o cadastro pelo número que
    estiver no texto (`_numero_do_bico`). O que não casa com nenhum bico
    cadastrado é listado em `fora_cadastro`, para não sumir calado.
    """
    cfg = TIPOS_CICLO["afericao"]
    filiais = _filiais_aplicaveis(cur, cod_empresa, filiais_consulta, cfg)
    codigos = [f["cod_filial"] for f in filiais] or [-1]

    cur.execute(
        """
        SELECT cod_filial, numero_bomba, numero_bico
        FROM bombas_bicos
        WHERE cod_empresa = %s AND cod_filial = ANY(%s)
        ORDER BY cod_filial, numero_bico
        """,
        (cod_empresa, codigos),
    )
    bicos_cadastro = {}
    for r in cur.fetchall() or []:
        bicos_cadastro.setdefault(r["cod_filial"], {})[int(r["numero_bico"])] = r["numero_bomba"]

    cur.execute(
        """
        SELECT cod_filial, numero_bico, diferenca_ml
        FROM afericoes
        WHERE cod_empresa = %s AND cod_filial = ANY(%s)
          AND data_afericao BETWEEN %s AND %s
        """,
        (cod_empresa, codigos, inicio, fim),
    )
    afericoes = {}
    for r in cur.fetchall() or []:
        afericoes.setdefault(r["cod_filial"], []).append(r)

    cur.execute(
        """
        SELECT cod_filial, justificativa
        FROM afericoes_justificativas
        WHERE cod_empresa = %s AND cod_filial = ANY(%s) AND ciclo_inicio = %s
        """,
        (cod_empresa, codigos, inicio),
    )
    justificativas = {r["cod_filial"]: r["justificativa"] for r in cur.fetchall() or []}
    justificados_bico = _bicos_justificados(cur, cod_empresa, codigos, inicio, inicio)

    resumo = []
    for f in filiais:
        cod = f["cod_filial"]
        cadastro = bicos_cadastro.get(cod, {})
        lista = afericoes.get(cod, [])
        numeros_aferidos = {numero_do_bico(a["numero_bico"]) for a in lista}
        aferidos = sorted(n for n in numeros_aferidos if n in cadastro)
        just_bicos = justificados_bico.get((cod, inicio), {})
        justificados = sorted(n for n in just_bicos if n in cadastro and n not in numeros_aferidos)
        faltam = sorted(n for n in cadastro if n not in numeros_aferidos and n not in just_bicos)
        fora_cadastro = sorted(
            {str(a["numero_bico"]).strip() for a in lista
             if numero_do_bico(a["numero_bico"]) not in cadastro}
        ) if cadastro else []
        fora_padrao = sum(1 for a in lista if abs(float(a["diferenca_ml"] or 0)) > limite_ml)

        if lista:
            if not cadastro:
                situacao = "AFERIDA"
            elif faltam:
                situacao = "PARCIAL"
            else:
                situacao = "COMPLETA"
        elif cod in justificativas:
            situacao = "JUSTIFICADA"
        else:
            situacao = "PENDENTE"

        resumo.append({
            "cod_filial": cod,
            "nome_filial": f["nome_filial"],
            "situacao": situacao,
            "qtd_afericoes": len(lista),
            "fora_padrao": fora_padrao,
            "bicos_cadastrados": len(cadastro),
            "bicos_aferidos": len(aferidos),
            "aferidos": [{"bico": n, "bomba": cadastro[n]} for n in aferidos],
            "faltam": [{"bico": n, "bomba": cadastro[n]} for n in faltam],
            "justificados": [
                {"bico": n, "bomba": cadastro[n], "justificativa": just_bicos[n]} for n in justificados
            ],
            "fora_cadastro": fora_cadastro,
            "justificativa": justificativas.get(cod),
        })
    return resumo
