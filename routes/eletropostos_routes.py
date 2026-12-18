"""Vendas → Eletropostos (03/12/2026).

Venda de energia nos carregadores de carro elétrico. O portal da operadora
(JSL-CarCharge, sistema Voltbras) exporta o relatório de sessões em CSV — uma
linha por recarga —, que é importado para `eletropostos_sessoes`. Controle à
parte dos combustíveis: nada daqui entra em `vendas_diarias`.

    venda        = soma de VALOR_FINAL (o que o cliente pagou)
    operador     = venda × % do operador          (parâmetro, 15% na EMP012)
    energia      = kWh × custo do kWh da concessionária (parâmetro; em branco
                   enquanto não se sabe — a margem sai sem ele, e a tela avisa)
    margem bruta = venda − operador − energia

Nada disso é gravado: os parâmetros valem por vigência (do mês dela até a
próxima) e são aplicados na consulta.

As rotas ficam no blueprint de Vendas (prefixo /vendas); este arquivo é
importado no fim de vendas_routes.py.
"""
import calendar
import csv
import io
import unicodedata
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from flask import render_template, session, redirect, url_for, request, flash, jsonify
from psycopg2.extras import RealDictCursor

from db import get_connection, copiar_linhas
from security_helpers import permissao_obrigatoria, usuario_tem_permissao
from routes.sistema_routes import url_voltar_do_ramo
from routes.vendas_routes import vendas_bp, formatar_numero_br, cor_excel_51

FUSO = ZoneInfo("America/Recife")

OPCOES_ELETROPOSTOS = [
    "MENU_ELETROPOSTOS",
    "CONSULTAR_ELETROPOSTOS_SINTETICAS",
    "CONSULTAR_ELETROPOSTOS_DIARIAS",
    "IMPORTAR_ELETROPOSTOS",
    "CONFIGURAR_ELETROPOSTOS",
]

# % do operador quando a empresa não tem parâmetro nenhum cadastrado.
PCT_OPERADOR_PADRAO = Decimal("15")

MESES = ["", "Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho",
         "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]
MESES_CURTOS = ["", "jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago",
                "set", "out", "nov", "dez"]
DIAS_SEMANA = ["seg", "ter", "qua", "qui", "sex", "sáb", "dom"]

METODOS_PAGAMENTO = {"PaymentCard": "Cartão", "Wallet": "Carteira"}
STATUS_PAGAMENTO = {"Captured": "Pago", "Cancelled": "Cancelado",
                    "PreAuthorized": "Pré-autorizado", "Refunded": "Reembolsado"}

# Colunas do CSV que a importação exige. As demais são lidas se vierem.
COLUNAS_OBRIGATORIAS = [
    "ID_DA_SESSAO", "ELETROPOSTO", "INICIO_DA_TRANSFERENCIA_DE_ENERGIA",
    "ENERGIA_CONSUMIDA_kWh", "VALOR_FINAL",
]

# (coluna no banco, coluna no CSV, conversor)
COLUNAS_SESSAO = [
    ("id_estacao", "ID_DA_ESTACAO", "texto"),
    ("id_conector", "ID_DO_CONECTOR", "texto"),
    ("tipo_conector", "TIPO_DO_CONECTOR", "texto"),
    ("potencia_kw", "POTENCIA_MAXIMA_DO_CONECTOR_KW", "numero"),
    ("tipo_corrente", "TIPO_DA_CORRENTE_DO_CONECTOR", "texto"),
    ("status_sessao", "STATUS", "texto"),
    ("fim", "FIM_DA_TRANSFERENCIA_DE_ENERGIA", "data_hora"),
    ("energia_kwh", "ENERGIA_CONSUMIDA_kWh", "numero0"),
    ("duracao", "DURACAO_DA_RECARGA_hh_mm_ss", "texto"),
    ("id_consumidor", "ID_DO_CONSUMIDOR", "texto"),
    ("metodo_desbloqueio", "METODO_DE_DESBLOQUEIO", "texto"),
    ("id_pagamento", "ID_DO_PAGAMENTO", "texto"),
    ("status_pagamento", "STATUS_DO_PAGAMENTO", "texto"),
    ("metodo_pagamento", "METODO_DE_PAGAMENTO", "texto"),
    ("cupom", "CUPOM_APLICADO", "texto"),
    ("valor_antes_desconto", "VALOR_ANTES_DO_DESCONTO", "numero0"),
    ("valor_pre_autorizado", "VALOR_PRE_AUTORIZADO", "numero0"),
    ("valor_capturado", "VALOR_CAPTURADO", "numero0"),
    ("valor_reembolsado", "VALOR_REEMBOLSADO", "numero0"),
    ("valor_final", "VALOR_FINAL", "numero0"),
    ("tempo_ocioso_cobrado", "TEMPO_OCIOSO_COBRADO", "texto"),
    ("custo_ociosidade", "CUSTO_DA_OCIOSIDADE", "numero0"),
]


# Quadros por posto: postos nas colunas, as métricas nas linhas (o padrão do
# sistema). (rótulo, chave em _resultado, casas decimais)
METRICAS_RESUMO = [
    ("Sessões", "sessoes", 0),
    ("Energia vendida (kWh)", "kwh", 1),
    ("Venda (R$)", "venda", 2),
    ("Preço médio (R$/kWh)", "preco_kwh", 2),
    ("Operador (R$)", "operador", 2),
    ("Energia concessionária (R$)", "energia", 2),
    ("Margem bruta (R$)", "mb", 2),
    ("Margem bruta (R$/kWh)", "mb_kwh", 2),
    ("Margem bruta (%)", "mb_pct", 1),
]
METRICAS_PROJECAO = [
    ("Sessões", "sessoes", 0),
    ("Energia vendida (kWh)", "kwh", 1),
    ("Venda (R$)", "venda", 2),
    ("Operador (R$)", "operador", 2),
    ("Energia concessionária (R$)", "energia", 2),
    ("Margem bruta (R$)", "mb", 2),
]
# Quadro Ponta × Fora da ponta (cada linha aparece nas duas faixas)
METRICAS_FAIXA = [
    ("Sessões", "sessoes", 0),
    ("Energia vendida (kWh)", "kwh", 1),
    ("Venda (R$)", "venda", 2),
    ("Preço de venda (R$/kWh)", "preco_kwh", 2),
    ("Custo da energia (R$/kWh)", "custo_kwh", 4),
    ("Energia concessionária (R$)", "energia", 2),
    ("Margem bruta (R$)", "mb", 2),
    ("Margem bruta (R$/kWh)", "mb_kwh", 2),
]


def _faixas(sessoes, kwh, venda, sessoes_ponta, kwh_ponta, venda_ponta, pct, custos):
    """Um posto partido em ponta e fora da ponta, cada faixa com o seu custo."""
    kwh, kwh_ponta = Decimal(str(kwh or 0)), Decimal(str(kwh_ponta or 0))
    venda, venda_ponta = Decimal(str(venda or 0)), Decimal(str(venda_ponta or 0))
    fora_custo, ponta_custo = custos
    ponta = _resultado(venda_ponta, kwh_ponta, pct,
                       kwh_ponta * Decimal(str(ponta_custo)) if ponta_custo is not None else None)
    ponta["sessoes"] = int(sessoes_ponta)
    ponta["custo_kwh"] = ponta_custo
    fora = _resultado(venda - venda_ponta, kwh - kwh_ponta, pct,
                      (kwh - kwh_ponta) * Decimal(str(fora_custo)) if fora_custo is not None else None)
    fora["sessoes"] = int(sessoes) - int(sessoes_ponta)
    fora["custo_kwh"] = fora_custo
    return {"ponta": ponta, "fora": fora}


# =========================
# AUXILIARES
# =========================
def _hoje():
    return datetime.now(FUSO).date()


def _cod_empresa():
    return str(session["cod_empresa"]).strip()


def _normalizar(texto):
    """Maiúsculas, sem acento e sem espaço duplo — para casar o nome do arquivo."""
    texto = unicodedata.normalize("NFKD", str(texto or ""))
    texto = "".join(c for c in texto if not unicodedata.combining(c))
    return " ".join(texto.upper().split())


def _numero(texto):
    """'48,51' / '1.234,56' / '27.10' → Decimal. Vazio ou '-' → None.

    O arquivo mistura os formatos: dinheiro vem com vírgula decimal e a
    energia, com ponto. Com vírgula, o ponto é milhar; sem vírgula, é decimal.
    """
    t = str(texto or "").strip()
    if not t or t == "-":
        return None
    if "," in t:
        t = t.replace(".", "").replace(",", ".")
    try:
        return Decimal(t)
    except InvalidOperation:
        raise ValueError(f"número inválido: {texto!r}")


def _data_hora(texto):
    """'03/12/2026 - 02h03' → datetime. Vazio ou '-' → None."""
    t = str(texto or "").strip()
    if not t or t == "-":
        return None
    for formato in ("%d/%m/%Y - %Hh%M", "%d/%m/%Y %H:%M", "%d/%m/%Y"):
        try:
            return datetime.strptime(t, formato)
        except ValueError:
            continue
    raise ValueError(f"data inválida: {texto!r}")


def _converter(valor, tipo):
    if tipo == "texto":
        t = str(valor or "").strip()
        return None if t in ("", "-") else t
    if tipo == "numero":
        return _numero(valor)
    if tipo == "numero0":
        return _numero(valor) or Decimal("0")
    if tipo == "data_hora":
        return _data_hora(valor)
    raise ValueError(tipo)


def _pode(opcao):
    if str(session.get("tipo_global") or "").strip().lower() == "superusuario":
        return True
    return usuario_tem_permissao(session["id_usuario"], _cod_empresa(), "VENDAS", opcao)


def _permissoes():
    return {opcao: _pode(opcao) for opcao in OPCOES_ELETROPOSTOS}


def _fmt(valor, casas=2):
    if valor is None:
        return ""
    return formatar_numero_br(valor, casas)


def _postos(cur, cod_empresa, so_ativos=False):
    cur.execute(f"""
        SELECT e.id_eletroposto, e.cod_filial, e.nome_importacao, e.ativo, e.ordem,
               f.nome_filial
        FROM eletropostos e
        LEFT JOIN filiais f
               ON f.cod_empresa = e.cod_empresa AND f.cod_filial = e.cod_filial
        WHERE e.cod_empresa = %s
          {"AND e.ativo" if so_ativos else ""}
        ORDER BY e.ordem, e.cod_filial
    """, (cod_empresa,))
    return cur.fetchall()


def _nomes_filiais(cur, cod_empresa):
    cur.execute("""
        SELECT cod_filial, nome_filial FROM filiais
        WHERE cod_empresa = %s ORDER BY cod_filial
    """, (cod_empresa,))
    return {int(r["cod_filial"]): r["nome_filial"] for r in cur.fetchall()}


def _parametros(cur, cod_empresa):
    cur.execute("""
        SELECT id_eletroposto_parametro, vigencia, pct_operador, custo_kwh_energia, observacao
        FROM eletropostos_parametros
        WHERE cod_empresa = %s
        ORDER BY vigencia
    """, (cod_empresa,))
    return cur.fetchall()


def _parametro_do_mes(parametros, ano, mes):
    """A vigência mais recente que começa até o mês pedido."""
    escolhido = None
    for p in parametros:
        if p["vigencia"] <= date(ano, mes, 1):
            escolhido = p
    if escolhido:
        return escolhido["pct_operador"], escolhido["custo_kwh_energia"]
    return PCT_OPERADOR_PADRAO, None


# Horário de ponta da COSERN: 17h30 às 20h30, de segunda a sexta. A recarga
# é classificada pela hora de INÍCIO — é como o operador cobra os R$ 2,20 desde
# 01/12/2026 (começou às 17h43, paga 2,20 até o fim; às 17h23, 1,79 a recarga
# inteira). Feriados não são descontados. Calculado na consulta, nunca gravado.
SQL_PONTA = ("(EXTRACT(ISODOW FROM inicio) BETWEEN 1 AND 5 "
             "AND inicio::time >= TIME '17:30' AND inicio::time < TIME '20:30')")


def _eh_ponta(inicio):
    if not inicio or inicio.weekday() >= 5:
        return False
    hm = (inicio.hour, inicio.minute)
    return (17, 30) <= hm < (20, 30)


def _custos_postos(cur, cod_empresa):
    cur.execute("""
        SELECT id_eletroposto_custo, cod_filial, vigencia, custo_kwh_energia,
               custo_kwh_ponta, observacao
        FROM eletropostos_custos_energia
        WHERE cod_empresa = %s
        ORDER BY cod_filial, vigencia
    """, (cod_empresa,))
    return cur.fetchall()


def _custo_do_posto(parametros, custos_postos, ano, mes, cod_filial):
    """(custo fora da ponta, custo na ponta) do kWh do posto no mês.

    Vigência do próprio posto (a mais recente até o mês); sem ela, o custo
    único da empresa (eletropostos_parametros), igual nas duas faixas. Ponta
    em branco = mesmo custo de fora da ponta (tarifa B3 monômia).
    """
    escolhido = None
    for c in custos_postos:
        if int(c["cod_filial"]) == int(cod_filial) and c["vigencia"] <= date(ano, mes, 1):
            escolhido = c
    if escolhido:
        fora = escolhido["custo_kwh_energia"]
        ponta = escolhido["custo_kwh_ponta"]
        return fora, (ponta if ponta is not None else fora)
    _, custo = _parametro_do_mes(parametros, ano, mes)
    return custo, custo


def _energia(kwh, kwh_ponta, custos):
    """Custo da energia: kWh fora da ponta × custo fora + kWh na ponta × custo ponta."""
    fora, ponta = custos
    if fora is None:
        return None
    kwh = Decimal(str(kwh or 0))
    kwh_ponta = Decimal(str(kwh_ponta or 0))
    return (kwh - kwh_ponta) * Decimal(str(fora)) + kwh_ponta * Decimal(str(ponta))


def _somar_energia(a, b):
    if a is None:
        return b
    if b is None:
        return a
    return a + b


def _somar_resultados(itens, pct):
    """Total de vários postos: a energia é a soma da de cada um (cada posto
    tem o seu custo), não o kWh total vezes um custo só."""
    energia = None
    for i in itens:
        energia = _somar_energia(energia, i["energia"])
    total = _resultado(sum(i["venda"] for i in itens), sum(i["kwh"] for i in itens), pct, energia)
    if all("sessoes" in i for i in itens):
        total["sessoes"] = sum(i["sessoes"] for i in itens)
    return total


def _resultado(venda, kwh, pct, energia=None):
    """Operador e margem bruta de um total (nunca gravados). `energia` já vem
    calculada (posto a posto, faixa a faixa); None = custo não informado."""
    venda = Decimal(str(venda or 0))
    kwh = Decimal(str(kwh or 0))
    operador = venda * Decimal(str(pct)) / Decimal("100")
    energia = Decimal(str(energia)) if energia is not None else None
    mb = venda - operador - (energia or Decimal("0"))
    return {
        "venda": venda,
        "kwh": kwh,
        "operador": operador,
        "energia": energia,
        "mb": mb,
        "preco_kwh": (venda / kwh) if kwh else None,
        "mb_kwh": (mb / kwh) if kwh else None,
        "mb_pct": (mb / venda * 100) if venda else None,
    }


def _mes_anterior(ano, mes):
    return (ano - 1, 12) if mes == 1 else (ano, mes - 1)


def _mes_seguinte(ano, mes):
    return (ano + 1, 1) if mes == 12 else (ano, mes + 1)


def _meses_com_venda(cur, cod_empresa):
    cur.execute("""
        SELECT DISTINCT EXTRACT(YEAR FROM data)::int AS ano,
                        EXTRACT(MONTH FROM data)::int AS mes
        FROM eletropostos_sessoes
        WHERE cod_empresa = %s
        ORDER BY 1, 2
    """, (cod_empresa,))
    return [(r["ano"], r["mes"]) for r in cur.fetchall()]


def _navegacao_meses(meses, ano, mes):
    """(anterior, seguinte) entre os meses com venda, para as setas ← →."""
    anteriores = [m for m in meses if m < (ano, mes)]
    seguintes = [m for m in meses if m > (ano, mes)]
    return (anteriores[-1] if anteriores else None,
            seguintes[0] if seguintes else None)


# =========================
# MENU
# =========================
@vendas_bp.route("/eletropostos")
def menu_eletropostos():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode = _permissoes()
    if not any(pode.values()):
        flash("Você não tem permissão para acessar Eletropostos.", "error")
        return redirect(url_for("sistema.menu_vendas"))

    return render_template(
        "eletropostos/menu.html",
        nome_empresa=session.get("nome_empresa"),
        pode=pode,
        url_voltar=url_voltar_do_ramo(),
    )


# =========================
# IMPORTAÇÃO
# =========================
def ler_csv_sessoes(conteudo):
    """Lê o CSV de sessões do portal. Devolve (linhas, erros).

    Cada linha é um dict com as colunas do banco já convertidas, mais
    `id_sessao`, `nome_eletroposto`, `inicio` e `data`. ID repetido no arquivo
    fica com a última ocorrência.
    """
    for codificacao in ("utf-8-sig", "latin-1"):
        try:
            texto = conteudo.decode(codificacao)
            break
        except UnicodeDecodeError:
            continue

    primeira = texto.split("\n", 1)[0]
    separador = ";" if primeira.count(";") >= primeira.count(",") else ","
    leitor = csv.DictReader(io.StringIO(texto), delimiter=separador)

    cabecalho = [c.strip() for c in (leitor.fieldnames or [])]
    faltando = [c for c in COLUNAS_OBRIGATORIAS if c not in cabecalho]
    if faltando:
        raise ValueError(
            "O arquivo não parece ser o relatório de sessões do eletroposto "
            f"(faltam as colunas {', '.join(faltando)})."
        )

    linhas = {}
    erros = []
    for numero, bruto in enumerate(leitor, start=2):
        bruto = {(k or "").strip(): v for k, v in bruto.items()}
        id_sessao = (bruto.get("ID_DA_SESSAO") or "").strip()
        if not id_sessao:
            continue
        try:
            inicio = _data_hora(bruto.get("INICIO_DA_TRANSFERENCIA_DE_ENERGIA"))
            if inicio is None:
                raise ValueError("sessão sem data de início")
            linha = {
                "id_sessao": id_sessao,
                "nome_eletroposto": (bruto.get("ELETROPOSTO") or "").strip(),
                "inicio": inicio,
                "data": inicio.date(),
            }
            for coluna, coluna_csv, tipo in COLUNAS_SESSAO:
                linha[coluna] = _converter(bruto.get(coluna_csv), tipo)
        except ValueError as e:
            erros.append(f"Linha {numero}: {e}")
            continue
        linhas[id_sessao] = linha

    return list(linhas.values()), erros


def gravar_sessoes(cur, cod_empresa, linhas, mapa_postos):
    """Grava as sessões cujo eletroposto está cadastrado.

    Reimportar não duplica: a sessão é única por empresa e ID, e a que já
    existe é atualizada (um pagamento pré-autorizado vira capturado depois).
    Devolve (novas, atualizadas, ignoradas por nome).
    """
    ignoradas = defaultdict(int)
    registros = []
    colunas = (["cod_empresa", "cod_filial", "id_sessao", "nome_eletroposto", "inicio", "data"]
               + [c for c, _, _ in COLUNAS_SESSAO])

    for linha in linhas:
        cod_filial = mapa_postos.get(_normalizar(linha["nome_eletroposto"]))
        if cod_filial is None:
            ignoradas[linha["nome_eletroposto"] or "(sem nome)"] += 1
            continue
        registro = dict(linha, cod_empresa=cod_empresa, cod_filial=cod_filial)
        registros.append(tuple(registro[c] for c in colunas))

    if not registros:
        return 0, 0, dict(ignoradas)

    # Recargas digitadas a partir da tela do portal (id_sessao 'TELA-...',
    # quando o arquivo exportado ainda não trazia o dia) saem assim que chega
    # um arquivo que cobre o horário delas: o arquivo traz a mesma recarga com
    # o ID verdadeiro, e as duas somariam.
    ate = max(l["inicio"] for l in linhas)
    cur.execute("""
        DELETE FROM eletropostos_sessoes
         WHERE cod_empresa = %s AND id_sessao LIKE 'TELA-%%' AND inicio <= %s
    """, (cod_empresa, ate))

    # COPY numa tabela temporária e um INSERT ... SELECT com upsert: o texto do
    # comando não cresce com o arquivo (ver copiar_linhas em db.py).
    cur.execute(f"""
        CREATE TEMP TABLE tmp_eletropostos_sessoes ON COMMIT DROP AS
        SELECT {", ".join(colunas)} FROM eletropostos_sessoes WITH NO DATA
    """)
    copiar_linhas(cur, "tmp_eletropostos_sessoes", colunas, registros)

    atualizar = ", ".join(f"{c} = EXCLUDED.{c}" for c in colunas
                          if c not in ("cod_empresa", "id_sessao"))
    cur.execute(f"""
        INSERT INTO eletropostos_sessoes ({", ".join(colunas)})
        SELECT {", ".join(colunas)} FROM tmp_eletropostos_sessoes
        ON CONFLICT (cod_empresa, id_sessao) DO UPDATE
           SET {atualizar}, atualizado_em = now()
        RETURNING (xmax = 0) AS nova
    """)
    resultado = [r["nova"] for r in cur.fetchall()]
    cur.execute("DROP TABLE IF EXISTS tmp_eletropostos_sessoes")
    novas = sum(1 for r in resultado if r)
    return novas, len(resultado) - novas, dict(ignoradas)


@vendas_bp.route("/eletropostos/importar", methods=["GET", "POST"])
@permissao_obrigatoria("VENDAS", "IMPORTAR_ELETROPOSTOS", redirecionar_para="vendas.menu_eletropostos")
def eletropostos_importar():
    cod_empresa = _cod_empresa()
    resultado = None
    erro = None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        postos = _postos(cur, cod_empresa, so_ativos=True)

        if request.method == "POST":
            arquivo = request.files.get("arquivo")
            try:
                if not arquivo or not arquivo.filename:
                    raise ValueError("Escolha o arquivo de sessões (.csv) exportado do portal.")
                if not postos:
                    raise ValueError("Nenhum eletroposto cadastrado para a empresa. "
                                     "Cadastre em Eletropostos → Configurações.")

                linhas, erros_linha = ler_csv_sessoes(arquivo.read())
                if not linhas:
                    raise ValueError("Nenhuma sessão encontrada no arquivo.")

                mapa = {_normalizar(p["nome_importacao"]): int(p["cod_filial"]) for p in postos}
                novas, atualizadas, ignoradas = gravar_sessoes(cur, cod_empresa, linhas, mapa)
                conn.commit()

                gravadas = [l for l in linhas if _normalizar(l["nome_eletroposto"]) in mapa]
                nomes = _nomes_filiais(cur, cod_empresa)
                por_posto = defaultdict(lambda: {"sessoes": 0, "kwh": Decimal(0), "venda": Decimal(0)})
                for l in gravadas:
                    cod = mapa[_normalizar(l["nome_eletroposto"])]
                    por_posto[cod]["sessoes"] += 1
                    por_posto[cod]["kwh"] += l["energia_kwh"]
                    por_posto[cod]["venda"] += l["valor_final"]

                resultado = {
                    "lidas": len(linhas),
                    "novas": novas,
                    "atualizadas": atualizadas,
                    "ignoradas": ignoradas,
                    "erros": erros_linha,
                    "data_min": min((l["data"] for l in gravadas), default=None),
                    "data_max": max((l["data"] for l in gravadas), default=None),
                    "postos": [
                        {"cod_filial": cod, "nome": nomes.get(cod, cod), **v}
                        for cod, v in sorted(por_posto.items())
                    ],
                }
                resultado["total_kwh"] = sum(p["kwh"] for p in resultado["postos"])
                resultado["total_venda"] = sum(p["venda"] for p in resultado["postos"])
                resultado["total_sessoes"] = sum(p["sessoes"] for p in resultado["postos"])
            except ValueError as e:
                conn.rollback()
                erro = str(e)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "eletropostos/importar.html",
        nome_empresa=session.get("nome_empresa"),
        postos=postos,
        resultado=resultado,
        erro=erro,
        fmt=_fmt,
        pode_configurar=_pode("CONFIGURAR_ELETROPOSTOS"),
        url_voltar=url_for("vendas.menu_eletropostos"),
    )


# =========================
# CONSULTAR VENDAS SINTÉTICAS
# =========================
def _ultima_importacao(cur, cod_empresa):
    """Data e hora (Recife) da última importação de sessões, ou None."""
    # Gravado pelo now() do banco, em UTC — Recife é UTC-3 fixo.
    cur.execute("""
        SELECT MAX(GREATEST(criado_em, COALESCE(atualizado_em, criado_em))) AS ultima
        FROM eletropostos_sessoes WHERE cod_empresa = %s
    """, (cod_empresa,))
    ultima = cur.fetchone()["ultima"]
    return ultima - timedelta(hours=3) if ultima else None


def _projecao_mes(cur, cod_empresa, ano, mes):
    """Projeção do mês por posto, ou None se o mês não é projetado.

    Só o mês mais recente com venda é projetado, e só enquanto faltar dia. A
    base é o que foi vendido **até a véspera da última importação**: o dia em
    que se importa vem pela metade e nunca entra, mesmo que a tela seja aberta
    dias depois sem importar de novo. Cada posto é
    projetado pelos dias em que de fato operou: posto que começou no meio do
    mês não é dividido pelos dias em que nem tinha carregador.
    """
    fim_mes = date(ano, mes, calendar.monthrange(ano, mes)[1])
    inicio_mes = date(ano, mes, 1)

    cur.execute("""
        SELECT MAX(data) AS ultima FROM eletropostos_sessoes WHERE cod_empresa = %s
    """, (cod_empresa,))
    ultima = cur.fetchone()["ultima"]
    if not ultima or (ultima.year, ultima.month) != (ano, mes):
        return None

    importado_em = _ultima_importacao(cur, cod_empresa)
    corte = min(ultima, importado_em.date() - timedelta(days=1))
    if corte >= fim_mes or corte < inicio_mes:
        return None

    cur.execute("""
        SELECT cod_filial,
               MIN(data) AS primeira,
               COUNT(*) FILTER (WHERE energia_kwh > 0 AND data <= %(corte)s
                                  AND data >= %(inicio)s) AS sessoes,
               COALESCE(SUM(energia_kwh) FILTER (WHERE data <= %(corte)s
                                                   AND data >= %(inicio)s), 0) AS kwh,
               COALESCE(SUM(valor_final) FILTER (WHERE data <= %(corte)s
                                                   AND data >= %(inicio)s), 0) AS venda,
               COUNT(*) FILTER (WHERE energia_kwh > 0 AND data <= %(corte)s
                                  AND data >= %(inicio)s AND {SQL_PONTA}) AS sessoes_ponta,
               COALESCE(SUM(energia_kwh) FILTER (WHERE data <= %(corte)s
                                   AND data >= %(inicio)s AND {SQL_PONTA}), 0) AS kwh_ponta,
               COALESCE(SUM(valor_final) FILTER (WHERE data <= %(corte)s
                                   AND data >= %(inicio)s AND {SQL_PONTA}), 0) AS venda_ponta
        FROM eletropostos_sessoes
        WHERE cod_empresa = %(emp)s AND data <= %(fim)s
        GROUP BY cod_filial
    """.replace("{SQL_PONTA}", SQL_PONTA), {"emp": cod_empresa, "corte": corte, "inicio": inicio_mes, "fim": fim_mes})

    postos = {}
    for r in cur.fetchall():
        comeco = max(r["primeira"], inicio_mes)
        if comeco > corte:
            # Só tem o dia da importação: não há base para projetar.
            continue
        dias_base = (corte - comeco).days + 1
        dias_mes = (fim_mes - comeco).days + 1
        fator = Decimal(dias_mes) / Decimal(dias_base)
        postos[int(r["cod_filial"])] = {
            "sessoes": int(r["sessoes"]),
            "kwh": Decimal(r["kwh"]),
            "venda": Decimal(r["venda"]),
            "sessoes_ponta": int(r["sessoes_ponta"]),
            "kwh_ponta": Decimal(r["kwh_ponta"]),
            "venda_ponta": Decimal(r["venda_ponta"]),
            "dias_base": dias_base,
            "dias_mes": dias_mes,
            "fator": fator,
        }

    return {"corte": corte, "fim_mes": fim_mes, "postos": postos,
            "corte_ontem": corte == _hoje() - timedelta(days=1)}


def _grade(meses, colunas, valores, projetados):
    """Meses nas linhas, postos nas colunas, TOTAL ao lado.

    Mapa de calor igual ao das Vendas Sintéticas: uma escala para todas as
    células de posto e outra só para a coluna TOTAL.
    """
    linhas = []
    for chave in meses:
        celulas = [valores.get((chave, c)) for c in colunas]
        reais = [v for v in celulas if v is not None]
        linhas.append({
            "ano": chave[0],
            "mes": chave[1],
            "rotulo": f"{MESES_CURTOS[chave[1]]}/{str(chave[0])[2:]}",
            "projetado": chave in projetados,
            "valores": celulas,
            "total": sum(reais) if reais else None,
        })

    todos = [v for l in linhas for v in l["valores"] if v]
    mn, mx = (min(todos), max(todos)) if todos else (0, 0)
    tot = [l["total"] for l in linhas if l["total"]]
    mnt, mxt = (min(tot), max(tot)) if tot else (0, 0)
    for l in linhas:
        l["cores"] = [cor_excel_51(v, mn, mx) if v else "" for v in l["valores"]]
        l["cor_total"] = cor_excel_51(l["total"], mnt, mxt) if l["total"] else ""
    return linhas


@vendas_bp.route("/eletropostos/sinteticas")
@permissao_obrigatoria("VENDAS", "CONSULTAR_ELETROPOSTOS_SINTETICAS",
                       redirecionar_para="vendas.menu_eletropostos")
def eletropostos_sinteticas():
    cod_empresa = _cod_empresa()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        meses = _meses_com_venda(cur, cod_empresa)
        parametros = _parametros(cur, cod_empresa)
        custos_postos = _custos_postos(cur, cod_empresa)
        nomes = _nomes_filiais(cur, cod_empresa)

        cur.execute(f"""
            SELECT EXTRACT(YEAR FROM data)::int AS ano,
                   EXTRACT(MONTH FROM data)::int AS mes,
                   cod_filial,
                   COUNT(*) FILTER (WHERE energia_kwh > 0) AS sessoes,
                   SUM(energia_kwh) AS kwh,
                   SUM(valor_final) AS venda,
                   COUNT(*) FILTER (WHERE energia_kwh > 0 AND {SQL_PONTA}) AS sessoes_ponta,
                   COALESCE(SUM(energia_kwh) FILTER (WHERE {SQL_PONTA}), 0) AS kwh_ponta,
                   COALESCE(SUM(valor_final) FILTER (WHERE {SQL_PONTA}), 0) AS venda_ponta,
                   MAX(data) AS ultima
            FROM eletropostos_sessoes
            WHERE cod_empresa = %s
            GROUP BY 1, 2, 3
        """, (cod_empresa,))
        agregados = cur.fetchall()

        cur.execute("SELECT MIN(data) AS d FROM eletropostos_sessoes WHERE cod_empresa = %s",
                    (cod_empresa,))
        primeira_data = cur.fetchone()["d"]
        importado_em = _ultima_importacao(cur, cod_empresa)

        projecao = None
        if meses:
            projecao = _projecao_mes(cur, cod_empresa, *meses[-1])
            if projecao:
                for c, p in projecao["postos"].items():
                    p["nome"] = nomes.get(c, c)
    finally:
        cur.close()
        conn.close()

    if not meses:
        return render_template(
            "eletropostos/sinteticas.html",
            nome_empresa=session.get("nome_empresa"),
            vazio=True,
            url_voltar=url_for("vendas.menu_eletropostos"),
        )

    ano = request.args.get("ano", type=int)
    mes = request.args.get("mes", type=int)
    if (ano, mes) not in meses:
        ano, mes = meses[-1]
    anterior, seguinte = _navegacao_meses(meses, ano, mes)

    colunas = sorted({int(r["cod_filial"]) for r in agregados})
    realizado = {((r["ano"], r["mes"]), int(r["cod_filial"])): r for r in agregados}
    mes_projetado = meses[-1] if projecao else None

    # Valores mensais por posto: o mês projetado entra com a projeção.
    sessoes, kwh, venda, mb = {}, {}, {}, {}
    for chave in meses:
        pct, _ = _parametro_do_mes(parametros, *chave)
        for c in colunas:
            r = realizado.get((chave, c))
            if not r:
                continue
            custos = _custo_do_posto(parametros, custos_postos, *chave, c)
            if chave == mes_projetado and c in projecao["postos"]:
                p = projecao["postos"][c]
                v_kwh, v_venda = p["kwh"] * p["fator"], p["venda"] * p["fator"]
                v_kwh_ponta = p["kwh_ponta"] * p["fator"]
                v_sessoes = Decimal(p["sessoes"]) * p["fator"]
            else:
                v_kwh, v_venda = Decimal(r["kwh"]), Decimal(r["venda"])
                v_kwh_ponta = Decimal(r["kwh_ponta"])
                v_sessoes = Decimal(r["sessoes"])
            res = _resultado(v_venda, v_kwh, pct, _energia(v_kwh, v_kwh_ponta, custos))
            sessoes[(chave, c)] = v_sessoes
            kwh[(chave, c)] = res["kwh"]
            venda[(chave, c)] = res["venda"]
            mb[(chave, c)] = res["mb"]

    projetados = {mes_projetado} if mes_projetado else set()
    grades = [
        {"titulo": "Sessões", "chave": "sessoes", "linhas": _grade(meses, colunas, sessoes, projetados), "casas": 0},
        {"titulo": "kWh", "chave": "kwh", "linhas": _grade(meses, colunas, kwh, projetados), "casas": 1},
        {"titulo": "Valores", "chave": "venda", "linhas": _grade(meses, colunas, venda, projetados), "casas": 2},
        {"titulo": "MB", "chave": "mb", "linhas": _grade(meses, colunas, mb, projetados), "casas": 2},
    ]

    # Rodapé de cada quadro: TOTAL dos meses e MÉDIA por mês (o mês em
    # andamento entra com a projeção, como está na grade). A média de cada
    # posto divide pelos meses em que ele teve venda.
    for g in grades:
        n_meses = len(g["linhas"])
        totais, medias = [], []
        for i in range(len(colunas)):
            vals = [l["valores"][i] for l in g["linhas"] if l["valores"][i] is not None]
            totais.append(sum(vals) if vals else None)
            medias.append(sum(vals) / len(vals) if vals else None)
        geral = [l["total"] for l in g["linhas"] if l["total"] is not None]
        g["rodape_total"] = {"valores": totais, "total": sum(geral) if geral else None}
        g["rodape_media"] = {"valores": medias,
                             "total": (sum(geral) / n_meses) if geral and n_meses else None}

    # Resumo do mês escolhido: realizado (até ontem, no mês projetado) e projeção.
    pct, _ = _parametro_do_mes(parametros, ano, mes)
    eh_projetado = (ano, mes) == mes_projetado
    # Um item por coluna das grades de cima (mesmos postos, mesma ordem), para
    # o resumo ficar alinhado com elas; posto sem venda no mês sai zerado.
    resumo = []
    faixas = []   # ponta × fora da ponta, por posto, no realizado do resumo
    custos_mes = []
    for c in colunas:
        custos = _custo_do_posto(parametros, custos_postos, ano, mes, c)
        custos_mes.append({"nome": nomes.get(c, c), "fora": custos[0], "ponta": custos[1]})
        r = realizado.get(((ano, mes), c))
        if not r:
            real = _resultado(0, 0, pct, None)
            real["sessoes"] = 0
            resumo.append({"cod_filial": c, "nome": nomes.get(c, c), "real": real, "proj": None})
            faixas.append(_faixas(0, 0, 0, 0, 0, 0, pct, custos))
            continue
        if eh_projetado and c in projecao["postos"]:
            p = projecao["postos"][c]
            base = (p["sessoes"], p["kwh"], p["venda"], p["sessoes_ponta"], p["kwh_ponta"], p["venda_ponta"])
            real = _resultado(p["venda"], p["kwh"], pct, _energia(p["kwh"], p["kwh_ponta"], custos))
            real["sessoes"] = p["sessoes"]
            f = p["fator"]
            proj = _resultado(p["venda"] * f, p["kwh"] * f, pct,
                              _energia(p["kwh"] * f, p["kwh_ponta"] * f, custos))
            proj["sessoes"] = Decimal(p["sessoes"]) * f
        else:
            base = (int(r["sessoes"]), r["kwh"], r["venda"], int(r["sessoes_ponta"]),
                    r["kwh_ponta"], r["venda_ponta"])
            real = _resultado(r["venda"], r["kwh"], pct, _energia(r["kwh"], r["kwh_ponta"], custos))
            real["sessoes"] = int(r["sessoes"])
            proj = None
        resumo.append({"cod_filial": c, "nome": nomes.get(c, c), "real": real, "proj": proj})
        faixas.append(_faixas(*base, pct, custos))

    def _somar(chave):
        itens = [l[chave] for l in resumo if l[chave]]
        if not itens:
            return None
        return _somar_resultados(itens, pct)

    total_faixas = {k: _somar_resultados([f[k] for f in faixas], pct) for k in ("ponta", "fora")}
    for k in ("ponta", "fora"):
        t = total_faixas[k]
        t["custo_kwh"] = (t["energia"] / t["kwh"]) if t["energia"] is not None and t["kwh"] else None

    # Quadro PROJEÇÃO / RESULTADO FINAL, no desenho do das Vendas Sintéticas de
    # combustíveis. "Por dia" divide pelos dias de operação do mês: do 1º dia
    # (ou da primeira recarga da empresa, se o eletroposto começou no meio do
    # mês) até o fim do mês.
    total_mes = (_somar("proj") if eh_projetado else None) or _somar("real")
    quadro = None
    if total_mes:
        fim_mes = date(ano, mes, calendar.monthrange(ano, mes)[1])
        comeco = max(primeira_data, date(ano, mes, 1)) if primeira_data else date(ano, mes, 1)
        dias = (fim_mes - comeco).days + 1
        quadro = {
            "titulo": "PROJEÇÃO" if eh_projetado else "RESULTADO FINAL",
            "periodo": f"{MESES_CURTOS[mes].capitalize()}/{str(ano)[2:]}",
            "dias": dias,
            "linhas": [
                ("SESSÕES", total_mes["sessoes"], 0, "sessoes"),
                ("kWh", total_mes["kwh"], 1, "kwh"),
                ("VALOR", total_mes["venda"], 2, "venda"),
                ("MB", total_mes["mb"], 2, "mb"),
                # MB/kWh, kWh/DIA e MB/DIA ficam de fora por enquanto (pedido
                # do cliente, 03/12/2026) — para voltar, readicionar aqui.
            ],
        }
        # Ao lado, o mesmo mês × 12: uma régua de quanto o eletroposto faria
        # no ano no ritmo atual. Só leitura, nada gravado.
        quadro["anual"] = [(rotulo, valor * 12 if valor is not None else None, casas)
                           for rotulo, valor, casas, _ in quadro["linhas"]]

    return render_template(
        "eletropostos/sinteticas.html",
        nome_empresa=session.get("nome_empresa"),
        vazio=False,
        quadro=quadro,
        atualizado_em=importado_em.strftime("%d/%m/%y %H:%M") if importado_em else None,
        ano=ano, mes=mes, nome_mes=MESES[mes],
        anterior=anterior, seguinte=seguinte,
        colunas=[{"cod": c, "nome": nomes.get(c, str(c))} for c in colunas],
        grades=grades,
        resumo=resumo,
        total_real=_somar("real"),
        total_proj=_somar("proj") if eh_projetado else None,
        eh_projetado=eh_projetado,
        projecao=projecao if eh_projetado else None,
        pct_operador=pct,
        custos_mes=custos_mes,
        colunas_faixas=[{"cod": c, "nome": nomes.get(c, str(c)), "f": f}
                        for c, f in zip(colunas, faixas)],
        total_faixas=total_faixas,
        metricas_faixa=METRICAS_FAIXA,
        fmt=_fmt,
        metricas=METRICAS_RESUMO,
        metricas_proj=METRICAS_PROJECAO,
        pode_configurar=_pode("CONFIGURAR_ELETROPOSTOS"),
        pode_diarias=_pode("CONSULTAR_ELETROPOSTOS_DIARIAS"),
        url_voltar=url_for("vendas.menu_eletropostos"),
    )


# =========================
# DETALHAMENTO (janela das Vendas Sintéticas)
# =========================
# Clicar numa célula da grade abre o mês daquele posto (ou de todos, no TOTAL)
# dia a dia; clicar no dia desce às recargas, uma a uma. Mesmo espírito do
# detalhamento das Vendas Sintéticas de combustíveis.
def _num(v):
    return float(v) if v is not None else None


@vendas_bp.route("/eletropostos/api/detalhe")
def eletropostos_api_detalhe():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return jsonify({"erro": "Sessão expirada."}), 401
    if not (_pode("CONSULTAR_ELETROPOSTOS_SINTETICAS") or _pode("CONSULTAR_ELETROPOSTOS_DIARIAS")):
        return jsonify({"erro": "Sem permissão."}), 403

    cod_empresa = _cod_empresa()
    ano = request.args.get("ano", type=int)
    mes = request.args.get("mes", type=int)
    filial = request.args.get("filial", type=int)
    dia = request.args.get("dia", type=int)
    metrica = request.args.get("metrica") if request.args.get("metrica") in (
        "sessoes", "kwh", "venda", "mb") else "venda"
    if not ano or not mes or not (1 <= mes <= 12):
        return jsonify({"erro": "Mês inválido."}), 400

    inicio = date(ano, mes, 1)
    fim = date(ano, mes, calendar.monthrange(ano, mes)[1])

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        nomes = _nomes_filiais(cur, cod_empresa)
        parametros = _parametros(cur, cod_empresa)
        custos_postos = _custos_postos(cur, cod_empresa)
        pct, _ = _parametro_do_mes(parametros, ano, mes)
        alvo = f"{filial} · {nomes.get(filial, filial)}" if filial else "Todos os eletropostos"
        filtro = "AND cod_filial = %(filial)s" if filial else ""
        params = {"emp": cod_empresa, "ini": inicio, "fim": fim, "filial": filial}

        if dia:
            if not (1 <= dia <= fim.day):
                return jsonify({"erro": "Dia inválido."}), 400
            params["dia"] = date(ano, mes, dia)
            cur.execute(f"""
                SELECT * FROM eletropostos_sessoes
                WHERE cod_empresa = %(emp)s AND data = %(dia)s {filtro}
                ORDER BY inicio, id_eletroposto_sessao
            """, params)
            linhas = []
            for s_ in cur.fetchall():
                linhas.append({
                    "inicio": s_["inicio"].strftime("%H:%M") if s_["inicio"] else "",
                    "fim": s_["fim"].strftime("%H:%M") if s_["fim"] else "",
                    "duracao": s_["duracao"] or "",
                    "posto": nomes.get(int(s_["cod_filial"]), s_["cod_filial"]),
                    "conector": s_["id_conector"] or "",
                    "kwh": _num(s_["energia_kwh"]),
                    "pagamento": METODOS_PAGAMENTO.get(s_["metodo_pagamento"], s_["metodo_pagamento"] or ""),
                    "situacao": STATUS_PAGAMENTO.get(s_["status_pagamento"], s_["status_pagamento"] or ""),
                    "pre_autorizado": _num(s_["valor_pre_autorizado"]),
                    "venda": _num(s_["valor_final"]),
                    "preco_kwh": _num(s_["valor_final"] / s_["energia_kwh"]) if s_["energia_kwh"] else None,
                    "ociosidade": _num(s_["custo_ociosidade"]),
                    "ponta": _eh_ponta(s_["inicio"]),
                })
            d = params["dia"]
            return jsonify({
                "tipo": "sessoes",
                "titulo": f"Recargas de {d.strftime('%d/%m/%Y')} ({DIAS_SEMANA[d.weekday()]})",
                "subtitulo": alvo,
                "linhas": linhas,
                "total": {
                    "kwh": sum(l["kwh"] or 0 for l in linhas),
                    "venda": sum(l["venda"] or 0 for l in linhas),
                    "ociosidade": sum(l["ociosidade"] or 0 for l in linhas),
                },
            })

        cur.execute(f"""
            SELECT data, cod_filial,
                   COUNT(*) FILTER (WHERE energia_kwh > 0) AS sessoes,
                   COUNT(*) FILTER (WHERE energia_kwh = 0) AS sem_energia,
                   SUM(energia_kwh) AS kwh,
                   SUM(valor_final) AS venda,
                   COALESCE(SUM(energia_kwh) FILTER (WHERE {SQL_PONTA}), 0) AS kwh_ponta
            FROM eletropostos_sessoes
            WHERE cod_empresa = %(emp)s AND data BETWEEN %(ini)s AND %(fim)s {filtro}
            GROUP BY data, cod_filial ORDER BY data
        """, params)
        # Um dia soma vários postos, cada um com o seu custo de energia.
        por_dia = {}
        for r in cur.fetchall():
            d = por_dia.setdefault(r["data"], {"data": r["data"], "sessoes": 0, "sem_energia": 0,
                                               "kwh": Decimal(0), "venda": Decimal(0), "energia": None})
            d["sessoes"] += int(r["sessoes"])
            d["sem_energia"] += int(r["sem_energia"])
            d["kwh"] += Decimal(r["kwh"] or 0)
            d["venda"] += Decimal(r["venda"] or 0)
            d["energia"] = _somar_energia(d["energia"], _energia(
                r["kwh"], r["kwh_ponta"],
                _custo_do_posto(parametros, custos_postos, ano, mes, r["cod_filial"])))
        dias = [por_dia[k] for k in sorted(por_dia)]

        meses = _meses_com_venda(cur, cod_empresa)
        projecao = _projecao_mes(cur, cod_empresa, *meses[-1]) if meses else None
    finally:
        cur.close()
        conn.close()

    def _linha(sessoes, sem_energia, kwh, venda, energia):
        r = _resultado(venda, kwh, pct, energia)
        return {"sessoes": sessoes, "sem_energia": sem_energia,
                "kwh": _num(r["kwh"]), "venda": _num(r["venda"]), "preco_kwh": _num(r["preco_kwh"]),
                "operador": _num(r["operador"]), "energia": _num(r["energia"]), "mb": _num(r["mb"])}

    linhas = []
    for r in dias:
        l = _linha(r["sessoes"], r["sem_energia"], r["kwh"], r["venda"], r["energia"])
        l.update(dia=r["data"].day, data=r["data"].strftime("%d/%m"),
                 semana=DIAS_SEMANA[r["data"].weekday()], fim_semana=r["data"].weekday() >= 5)
        linhas.append(l)

    # Mapa de calor na coluna clicada (dia contra dia).
    valores = [l[metrica] for l in linhas if l[metrica]]
    mn, mx = (min(valores), max(valores)) if valores else (0, 0)
    for l in linhas:
        l["cor"] = cor_excel_51(l[metrica], mn, mx) if l[metrica] else ""

    energia_total = None
    for r in dias:
        energia_total = _somar_energia(energia_total, r["energia"])
    total = _linha(sum(r["sessoes"] for r in dias), sum(r["sem_energia"] for r in dias),
                   sum(r["kwh"] for r in dias), sum(r["venda"] for r in dias), energia_total)

    media = None
    if linhas:
        n = len(linhas)
        media = {k: (total[k] / n if total[k] is not None else None)
                 for k in ("sessoes", "kwh", "venda", "operador", "energia", "mb")}
        media["dias"] = n

    proj = None
    if projecao and (ano, mes) == (projecao["fim_mes"].year, projecao["fim_mes"].month):
        postos = [(c, p) for c, p in projecao["postos"].items() if not filial or c == filial]
        if postos:
            energia = None
            for c, p in postos:
                energia = _somar_energia(energia, _energia(
                    p["kwh"] * p["fator"], p["kwh_ponta"] * p["fator"],
                    _custo_do_posto(parametros, custos_postos, ano, mes, c)))
            postos = [p for _, p in postos]
            r = _resultado(sum(p["venda"] * p["fator"] for p in postos),
                           sum(p["kwh"] * p["fator"] for p in postos), pct, energia)
            proj = {"sessoes": _num(sum(Decimal(p["sessoes"]) * p["fator"] for p in postos)),
                    "kwh": _num(r["kwh"]), "venda": _num(r["venda"]), "operador": _num(r["operador"]),
                    "energia": _num(r["energia"]), "mb": _num(r["mb"]),
                    "corte": projecao["corte"].strftime("%d/%m")}

    return jsonify({
        "tipo": "dias",
        "titulo": f"{MESES[mes]}/{ano} dia a dia",
        "subtitulo": alvo,
        "metrica": metrica,
        "ano": ano, "mes": mes, "filial": filial,
        "linhas": linhas,
        "total": total,
        "media": media,
        "projecao": proj,
    })


# =========================
# CONSULTAR VENDAS DIÁRIAS
# =========================
def _grades_por_dia(diarios, postos, nomes, ano, mes, filial):
    """Dias do mês nas linhas, postos nas colunas: uma grade de sessões (com
    energia) e outra de kWh. Mapa de calor como em _grade: uma escala para as
    células de posto e outra para a coluna TOTAL."""
    colunas = [{"cod": int(p["cod_filial"]), "nome": nomes.get(int(p["cod_filial"]), p["cod_filial"])}
               for p in postos if p["ativo"] and (not filial or int(p["cod_filial"]) == filial)]
    if not colunas:
        return {"colunas": [], "grades": []}
    valores = defaultdict(lambda: {"sessoes": 0, "kwh": Decimal(0)})
    for r in diarios:
        v = valores[(r["data"], int(r["cod_filial"]))]
        v["sessoes"] += int(r["sessoes"])
        v["kwh"] += Decimal(r["kwh"] or 0)

    # Só os dias que têm recarga (em algum posto): dia futuro ou ainda não
    # importado não vira linha em branco.
    com_venda = {d for d, _ in valores}
    dias = sorted(com_venda)
    grades = []
    for chave, titulo, casas in (("sessoes", "Sessões por dia", 0), ("kwh", "kWh por dia", 1)):
        linhas = []
        for d in dias:
            celulas = [valores[(d, c["cod"])][chave] if (d, c["cod"]) in valores else None
                       for c in colunas]
            reais = [v for v in celulas if v is not None]
            linhas.append({
                "data": d,
                "semana": DIAS_SEMANA[d.weekday()],
                "fim_semana": d.weekday() >= 5,
                "valores": celulas,
                "total": sum(reais) if reais else None,
            })
        todos = [v for l in linhas for v in l["valores"] if v]
        mn, mx = (min(todos), max(todos)) if todos else (0, 0)
        tot = [l["total"] for l in linhas if l["total"]]
        mnt, mxt = (min(tot), max(tot)) if tot else (0, 0)
        for l in linhas:
            l["cores"] = [cor_excel_51(v, mn, mx) if v else "" for v in l["valores"]]
            l["cor_total"] = cor_excel_51(l["total"], mnt, mxt) if l["total"] else ""

        # Média por dia com recarga em algum posto (o dia em que o posto
        # não vendeu entra como zero; dia futuro, não). Hoje fica fora da
        # média: o dia ainda está pela metade.
        hoje = _hoje()
        n = len([d for d in com_venda if d < hoje])
        soma_col = [sum(l["valores"][i] or 0 for l in linhas) for i in range(len(colunas))]
        media_col = [sum(l["valores"][i] or 0 for l in linhas if l["data"] < hoje)
                     for i in range(len(colunas))]
        grades.append({
            "chave": chave, "titulo": titulo, "casas": casas, "linhas": linhas,
            "total": {"valores": soma_col, "total": sum(soma_col)},
            "media": {"valores": [v / n if n else None for v in media_col],
                      "total": sum(media_col) / n if n else None},
        })
    return {"colunas": colunas, "grades": grades}


@vendas_bp.route("/eletropostos/diarias")
@permissao_obrigatoria("VENDAS", "CONSULTAR_ELETROPOSTOS_DIARIAS",
                       redirecionar_para="vendas.menu_eletropostos")
def eletropostos_diarias():
    cod_empresa = _cod_empresa()
    modo = request.args.get("modo") if request.args.get("modo") in ("dia", "sessoes") else "dia"
    filial = request.args.get("filial", type=int)
    dia_filtro = request.args.get("dia", type=int)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        meses = _meses_com_venda(cur, cod_empresa)
        parametros = _parametros(cur, cod_empresa)
        custos_postos = _custos_postos(cur, cod_empresa)
        nomes = _nomes_filiais(cur, cod_empresa)
        postos = _postos(cur, cod_empresa)

        ano = request.args.get("ano", type=int)
        mes = request.args.get("mes", type=int)
        if not ano or not mes or not (1 <= mes <= 12):
            ano, mes = meses[-1] if meses else (_hoje().year, _hoje().month)

        inicio = date(ano, mes, 1)
        fim = date(ano, mes, calendar.monthrange(ano, mes)[1])
        filtro_filial = "AND cod_filial = %(filial)s" if filial else ""
        params = {"emp": cod_empresa, "ini": inicio, "fim": fim, "filial": filial}

        cur.execute(f"""
            SELECT data, cod_filial,
                   COUNT(*) FILTER (WHERE energia_kwh > 0) AS sessoes,
                   COUNT(*) FILTER (WHERE energia_kwh = 0) AS sem_energia,
                   SUM(energia_kwh) AS kwh,
                   SUM(valor_final) AS venda,
                   SUM(custo_ociosidade) AS ociosidade,
                   COALESCE(SUM(energia_kwh) FILTER (WHERE {SQL_PONTA}), 0) AS kwh_ponta
            FROM eletropostos_sessoes
            WHERE cod_empresa = %(emp)s AND data BETWEEN %(ini)s AND %(fim)s
              {filtro_filial}
            GROUP BY data, cod_filial
        """, params)
        diarios = cur.fetchall()

        sessoes = []
        if modo == "sessoes":
            filtro_dia = ""
            if dia_filtro and 1 <= dia_filtro <= fim.day:
                params["dia"] = date(ano, mes, dia_filtro)
                filtro_dia = "AND data = %(dia)s"
            else:
                dia_filtro = None
            cur.execute(f"""
                SELECT * FROM eletropostos_sessoes
                WHERE cod_empresa = %(emp)s AND data BETWEEN %(ini)s AND %(fim)s
                  {filtro_filial} {filtro_dia}
                ORDER BY inicio DESC, id_eletroposto_sessao DESC
            """, params)
            sessoes = cur.fetchall()
    finally:
        cur.close()
        conn.close()

    pct, _ = _parametro_do_mes(parametros, ano, mes)
    anterior, seguinte = _mes_anterior(ano, mes), _mes_seguinte(ano, mes)
    custos_mes = [
        {"nome": nomes.get(int(p["cod_filial"]), p["cod_filial"]),
         **dict(zip(("fora", "ponta"),
                    _custo_do_posto(parametros, custos_postos, ano, mes, p["cod_filial"])))}
        for p in postos if p["ativo"] and (not filial or p["cod_filial"] == filial)
    ]

    # Por dia (todos os postos filtrados somados). A energia é somada posto a
    # posto: cada um tem o seu custo.
    vazio = lambda: {"sessoes": 0, "sem_energia": 0, "kwh": 0, "venda": 0, "ociosidade": 0, "energia": None}
    por_dia = defaultdict(vazio)
    por_posto = defaultdict(vazio)
    for r in diarios:
        energia = _energia(r["kwh"], r["kwh_ponta"],
                           _custo_do_posto(parametros, custos_postos, ano, mes, r["cod_filial"]))
        for alvo in (por_dia[r["data"]], por_posto[int(r["cod_filial"])]):
            alvo["energia"] = _somar_energia(alvo["energia"], energia)
            alvo["sessoes"] += int(r["sessoes"])
            alvo["sem_energia"] += int(r["sem_energia"])
            alvo["kwh"] += Decimal(r["kwh"] or 0)
            alvo["venda"] += Decimal(r["venda"] or 0)
            alvo["ociosidade"] += Decimal(r["ociosidade"] or 0)

    def _linha(soma):
        res = _resultado(soma["venda"], soma["kwh"], pct, soma["energia"])
        res.update(sessoes=soma["sessoes"], sem_energia=soma["sem_energia"],
                   ociosidade=soma["ociosidade"])
        return res

    # Do primeiro ao último dia com recarga no mês: dia vazio no meio aparece
    # ("sem recarga"); antes da primeira, o posto nem operava.
    ultimo_dia = max(por_dia) if por_dia else None
    dias = []
    if ultimo_dia:
        d = min(por_dia)
        while d <= ultimo_dia:
            soma = por_dia.get(d)
            dias.append({
                "data": d,
                "semana": DIAS_SEMANA[d.weekday()],
                "fim_semana": d.weekday() >= 5,
                "res": _linha(soma) if soma else None,
            })
            d += timedelta(days=1)

    vendas_dia = [x["res"]["venda"] for x in dias if x["res"] and x["res"]["venda"]]
    mn, mx = (min(vendas_dia), max(vendas_dia)) if vendas_dia else (0, 0)
    for x in dias:
        x["cor"] = cor_excel_51(x["res"]["venda"], mn, mx) if x["res"] and x["res"]["venda"] else ""

    soma_total = vazio()
    for soma in por_dia.values():
        for k in ("sessoes", "sem_energia", "kwh", "venda", "ociosidade"):
            soma_total[k] += soma[k]
        soma_total["energia"] = _somar_energia(soma_total["energia"], soma["energia"])

    resumo_postos = [
        {"cod_filial": c, "nome": nomes.get(c, c), "res": _linha(s)}
        for c, s in sorted(por_posto.items())
    ]

    grades_dia = _grades_por_dia(diarios, postos, nomes, ano, mes, filial)

    lista = []
    for s in sessoes:
        lista.append({
            **s,
            "posto": nomes.get(int(s["cod_filial"]), s["cod_filial"]),
            "metodo": METODOS_PAGAMENTO.get(s["metodo_pagamento"], s["metodo_pagamento"] or ""),
            "status_pag": STATUS_PAGAMENTO.get(s["status_pagamento"], s["status_pagamento"] or ""),
            "preco_kwh": (s["valor_final"] / s["energia_kwh"]) if s["energia_kwh"] else None,
            "ponta": _eh_ponta(s["inicio"]),
        })

    return render_template(
        "eletropostos/diarias.html",
        nome_empresa=session.get("nome_empresa"),
        ano=ano, mes=mes, nome_mes=MESES[mes], meses=MESES,
        anterior=anterior, seguinte=seguinte,
        modo=modo, filial=filial, dia_filtro=dia_filtro,
        postos=postos,
        dias=dias,
        total=_linha(soma_total) if por_dia else None,
        resumo_postos=resumo_postos,
        grades_dia=grades_dia,
        metricas=METRICAS_RESUMO,
        sessoes=lista,
        total_sessoes={
            "kwh": sum(s["energia_kwh"] for s in sessoes),
            "venda": sum(s["valor_final"] for s in sessoes),
            "ociosidade": sum(s["custo_ociosidade"] for s in sessoes),
        },
        pct_operador=pct,
        custos_mes=custos_mes,
        fmt=_fmt,
        url_voltar=url_for("vendas.menu_eletropostos"),
    )


# =========================
# CONFIGURAÇÕES
# =========================
@vendas_bp.route("/eletropostos/configurar", methods=["GET", "POST"])
@permissao_obrigatoria("VENDAS", "CONFIGURAR_ELETROPOSTOS", redirecionar_para="vendas.menu_eletropostos")
def eletropostos_configurar():
    cod_empresa = _cod_empresa()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        if request.method == "POST":
            acao = request.form.get("acao")
            try:
                mensagem = _salvar_configuracao(cur, cod_empresa, acao, request.form)
                conn.commit()
                flash(mensagem, "success")
            except ValueError as e:
                conn.rollback()
                flash(str(e), "error")
            return redirect(url_for("vendas.eletropostos_configurar"))

        postos = _postos(cur, cod_empresa)
        cur.execute("""
            SELECT cod_filial, COUNT(*) AS n FROM eletropostos_sessoes
            WHERE cod_empresa = %s GROUP BY cod_filial
        """, (cod_empresa,))
        sessoes_por_filial = {int(r["cod_filial"]): int(r["n"]) for r in cur.fetchall()}
        cur.execute("""
            SELECT cod_filial, nome_filial FROM filiais
            WHERE cod_empresa = %s AND ativo = TRUE ORDER BY cod_filial
        """, (cod_empresa,))
        filiais = cur.fetchall()
        parametros = list(reversed(_parametros(cur, cod_empresa)))
        custos_postos = _custos_postos(cur, cod_empresa)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "eletropostos/configurar.html",
        nome_empresa=session.get("nome_empresa"),
        postos=postos,
        sessoes_por_filial=sessoes_por_filial,
        filiais=filiais,
        parametros=parametros,
        custos_postos=custos_postos,
        meses=MESES,
        ano_atual=_hoje().year,
        mes_atual=_hoje().month,
        fmt=_fmt,
        url_voltar=url_for("vendas.menu_eletropostos"),
    )


def _salvar_configuracao(cur, cod_empresa, acao, form):
    if acao == "salvar_posto":
        id_posto = form.get("id_eletroposto", type=int)
        cod_filial = form.get("cod_filial", type=int)
        nome = " ".join((form.get("nome_importacao") or "").split())
        ativo = form.get("ativo") == "1"
        ordem = form.get("ordem", type=int) or 10
        if not cod_filial:
            raise ValueError("Escolha o posto.")
        if not nome:
            raise ValueError("Informe como o posto vem escrito no arquivo (coluna ELETROPOSTO).")
        cur.execute("SELECT 1 FROM filiais WHERE cod_empresa = %s AND cod_filial = %s",
                    (cod_empresa, cod_filial))
        if not cur.fetchone():
            raise ValueError("Posto inexistente.")

        cur.execute("""
            SELECT id_eletroposto, cod_filial, nome_importacao FROM eletropostos
            WHERE cod_empresa = %s AND id_eletroposto IS DISTINCT FROM %s
        """, (cod_empresa, id_posto))
        for outro in cur.fetchall():
            if _normalizar(outro["nome_importacao"]) == _normalizar(nome):
                raise ValueError(f"O texto “{nome}” já está ligado a outro posto.")

        if id_posto:
            cur.execute("""
                UPDATE eletropostos
                   SET cod_filial = %s, nome_importacao = %s, ativo = %s, ordem = %s,
                       atualizado_em = now()
                 WHERE id_eletroposto = %s AND cod_empresa = %s
            """, (cod_filial, nome, ativo, ordem, id_posto, cod_empresa))
            if cur.rowcount == 0:
                raise ValueError("Eletroposto não encontrado.")
            return "Eletroposto atualizado."
        cur.execute("""
            INSERT INTO eletropostos (cod_empresa, cod_filial, nome_importacao, ativo, ordem)
            VALUES (%s, %s, %s, %s, %s)
        """, (cod_empresa, cod_filial, nome, ativo, ordem))
        return "Eletroposto incluído."

    if acao == "excluir_posto":
        id_posto = form.get("id_eletroposto", type=int)
        cur.execute("""
            SELECT e.cod_filial,
                   EXISTS (SELECT 1 FROM eletropostos_sessoes s
                           WHERE s.cod_empresa = e.cod_empresa AND s.cod_filial = e.cod_filial) AS tem
            FROM eletropostos e WHERE e.id_eletroposto = %s AND e.cod_empresa = %s
        """, (id_posto, cod_empresa))
        r = cur.fetchone()
        if not r:
            raise ValueError("Eletroposto não encontrado.")
        if r["tem"]:
            raise ValueError("Este posto já tem vendas importadas: desmarque Ativo em vez de excluir.")
        cur.execute("DELETE FROM eletropostos WHERE id_eletroposto = %s AND cod_empresa = %s",
                    (id_posto, cod_empresa))
        return "Eletroposto excluído."

    if acao == "salvar_parametro":
        id_param = form.get("id_eletroposto_parametro", type=int)
        ano = form.get("ano", type=int)
        mes = form.get("mes", type=int)
        if not ano or not mes or not (1 <= mes <= 12) or not (2000 <= ano <= 2100):
            raise ValueError("Informe o mês e o ano de início da vigência.")
        pct = _numero(form.get("pct_operador"))
        if pct is None or pct < 0 or pct >= 100:
            raise ValueError("Informe o % do operador (entre 0 e 99,99).")
        custo_txt = (form.get("custo_kwh_energia") or "").strip()
        custo = _numero(custo_txt) if custo_txt else None
        if custo is not None and custo < 0:
            raise ValueError("O custo do kWh não pode ser negativo.")
        observacao = (form.get("observacao") or "").strip() or None
        vigencia = date(ano, mes, 1)

        cur.execute("""
            SELECT id_eletroposto_parametro FROM eletropostos_parametros
            WHERE cod_empresa = %s AND vigencia = %s
              AND id_eletroposto_parametro IS DISTINCT FROM %s
        """, (cod_empresa, vigencia, id_param))
        if cur.fetchone():
            raise ValueError(f"Já existe vigência em {mes:02d}/{ano}: edite a existente.")

        if id_param:
            cur.execute("""
                UPDATE eletropostos_parametros
                   SET vigencia = %s, pct_operador = %s, custo_kwh_energia = %s,
                       observacao = %s, atualizado_em = now()
                 WHERE id_eletroposto_parametro = %s AND cod_empresa = %s
            """, (vigencia, pct, custo, observacao, id_param, cod_empresa))
            if cur.rowcount == 0:
                raise ValueError("Vigência não encontrada.")
            return "Parâmetros atualizados."
        cur.execute("""
            INSERT INTO eletropostos_parametros
                (cod_empresa, vigencia, pct_operador, custo_kwh_energia, observacao)
            VALUES (%s, %s, %s, %s, %s)
        """, (cod_empresa, vigencia, pct, custo, observacao))
        return "Vigência incluída."

    if acao == "salvar_custo":
        id_custo = form.get("id_eletroposto_custo", type=int)
        cod_filial = form.get("cod_filial", type=int)
        ano = form.get("ano", type=int)
        mes = form.get("mes", type=int)
        if not cod_filial:
            raise ValueError("Escolha o posto.")
        if not ano or not mes or not (1 <= mes <= 12) or not (2000 <= ano <= 2100):
            raise ValueError("Informe o mês e o ano de início da vigência.")
        fora = _numero(form.get("custo_kwh_energia"))
        if fora is None or fora < 0:
            raise ValueError("Informe o custo do kWh fora da ponta (ou o único, se a tarifa não separa).")
        ponta_txt = (form.get("custo_kwh_ponta") or "").strip()
        ponta = _numero(ponta_txt) if ponta_txt else None
        if ponta is not None and ponta < 0:
            raise ValueError("O custo da ponta não pode ser negativo.")
        observacao = (form.get("observacao") or "").strip() or None
        vigencia = date(ano, mes, 1)
        cur.execute("""
            SELECT 1 FROM eletropostos_custos_energia
            WHERE cod_empresa = %s AND cod_filial = %s AND vigencia = %s
              AND id_eletroposto_custo IS DISTINCT FROM %s
        """, (cod_empresa, cod_filial, vigencia, id_custo))
        if cur.fetchone():
            raise ValueError(f"Esse posto já tem custo a partir de {mes:02d}/{ano}: edite o existente.")
        if id_custo:
            cur.execute("""
                UPDATE eletropostos_custos_energia
                   SET cod_filial = %s, vigencia = %s, custo_kwh_energia = %s,
                       custo_kwh_ponta = %s, observacao = %s, atualizado_em = now()
                 WHERE id_eletroposto_custo = %s AND cod_empresa = %s
            """, (cod_filial, vigencia, fora, ponta, observacao, id_custo, cod_empresa))
            if cur.rowcount == 0:
                raise ValueError("Custo não encontrado.")
            return "Custo do posto atualizado."
        cur.execute("""
            INSERT INTO eletropostos_custos_energia
                (cod_empresa, cod_filial, vigencia, custo_kwh_energia, custo_kwh_ponta, observacao)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (cod_empresa, cod_filial, vigencia, fora, ponta, observacao))
        return "Custo do posto incluído."

    if acao == "excluir_custo":
        cur.execute("""
            DELETE FROM eletropostos_custos_energia
            WHERE id_eletroposto_custo = %s AND cod_empresa = %s
        """, (form.get("id_eletroposto_custo", type=int), cod_empresa))
        if cur.rowcount == 0:
            raise ValueError("Custo não encontrado.")
        return "Custo do posto excluído."

    if acao == "excluir_parametro":
        cur.execute("""
            DELETE FROM eletropostos_parametros
            WHERE id_eletroposto_parametro = %s AND cod_empresa = %s
        """, (form.get("id_eletroposto_parametro", type=int), cod_empresa))
        if cur.rowcount == 0:
            raise ValueError("Vigência não encontrada.")
        return "Vigência excluída."

    raise ValueError("Ação desconhecida.")
