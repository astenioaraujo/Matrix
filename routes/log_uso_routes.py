"""Consulta do log de uso (o "L" no canto de cada tela).

Por enquanto só o superusuário (bypass); a permissão CONFIGURACOES/LOG_USO
existe para liberar depois a quem for autorizado. Mostra só a empresa aberta
e só os últimos 6 meses (o expurgo também apaga o que passou disso).
"""

from datetime import date, datetime, timedelta, time as dtime

from urllib.parse import urlsplit

from flask import Blueprint, render_template, request, session, redirect, url_for, flash
from psycopg2.extras import RealDictCursor

from db import get_connection
from security_helpers import usuario_tem_permissao
from services.log_uso_service import MESES_RETENCAO

log_uso_bp = Blueprint("log_uso", __name__, url_prefix="/log-uso")

FUSO_HORAS = 3            # o banco grava em UTC; Recife é UTC-3 fixo
PERIODOS = {"1": "Só o dia", "7": "7 dias até a data", "30": "30 dias até a data"}
TIPOS = {"LOGIN": "Login", "EMPRESA": "Troca de empresa", "TELA": "Tela aberta", "ACAO": "Ação"}
LIMITE_LINHAS = 2000


def _hoje_br():
    return (datetime.utcnow() - timedelta(hours=FUSO_HORAS)).date()


def _pode():
    if session.get("tipo_global") == "superusuario":
        return True
    return usuario_tem_permissao(session["id_usuario"], str(session["cod_empresa"]).strip(),
                                 "CONFIGURACOES", "LOG_USO")


def _origem():
    """Tela de onde o log foi aberto (caminho interno), para o Voltar e o ✕.

    Na abertura sai do Referer do clique no "L"; daí em diante anda no `de` da
    URL, porque ao filtrar o Referer passa a ser o próprio log.
    """
    de = (request.args.get("de") or "").strip()
    if not de:
        ref = urlsplit(request.referrer or "")
        if ref.netloc == request.host:
            de = ref.path + (f"?{ref.query}" if ref.query else "")
    # só caminho do próprio sistema: nada de "//site" nem "/\\site"
    if (not de.startswith("/") or de.startswith("//") or "\\" in de
            or any(ord(c) < 32 for c in de) or de.startswith(log_uso_bp.url_prefix)):
        return ""
    return de


@log_uso_bp.route("/")
def consultar():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))
    if "cod_empresa" not in session:
        return redirect(url_for("auth.escolher_empresa"))
    if not _pode():
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("sistema.selecionar_sistema"))

    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = _hoje_br()
    limite_antigo = hoje - timedelta(days=31 * MESES_RETENCAO)

    try:
        dia = date.fromisoformat(request.args.get("data") or "")
    except ValueError:
        dia = hoje
    dia = min(max(dia, limite_antigo), hoje)
    periodo = request.args.get("periodo") or "1"
    if periodo not in PERIODOS:
        periodo = "1"
    origem = _origem()
    endpoint = (request.args.get("ep") or "").strip()
    tipo = (request.args.get("tipo") or "").strip().upper()
    if tipo not in TIPOS:
        tipo = ""
    try:
        id_usuario = int(request.args.get("usuario") or 0) or None
    except ValueError:
        id_usuario = None

    inicio_local = datetime.combine(dia - timedelta(days=int(periodo) - 1), dtime.min)
    fim_local = datetime.combine(dia + timedelta(days=1), dtime.min)
    inicio_utc = inicio_local + timedelta(hours=FUSO_HORAS)
    fim_utc = fim_local + timedelta(hours=FUSO_HORAS)

    filtros = ["cod_empresa = %s", "criado_em >= %s", "criado_em < %s",
               f"criado_em >= now() - interval '{MESES_RETENCAO} months'"]
    valores = [cod_empresa, inicio_utc, fim_utc]
    if endpoint:
        filtros.append("endpoint = %s")
        valores.append(endpoint)
    if tipo:
        filtros.append("tipo = %s")
        valores.append(tipo)
    if id_usuario:
        filtros.append("id_usuario = %s")
        valores.append(id_usuario)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute(f"""
            SELECT id_usuario, nome_usuario, tipo, endpoint, tela, resumo, criado_em
            FROM log_uso
            WHERE {' AND '.join(filtros)}
            ORDER BY criado_em DESC
            LIMIT {LIMITE_LINHAS + 1}
        """, valores)
        linhas = cur.fetchall()
        # usuários do filtro: os que aparecem no log da empresa no período
        cur.execute("""
            SELECT DISTINCT id_usuario, nome_usuario
            FROM log_uso
            WHERE cod_empresa = %s AND criado_em >= %s AND criado_em < %s
            ORDER BY nome_usuario
        """, (cod_empresa, inicio_utc, fim_utc))
        usuarios = cur.fetchall()
        tela_nome = None
        if endpoint:
            cur.execute("""
                SELECT tela FROM log_uso
                WHERE cod_empresa = %s AND endpoint = %s AND tipo = 'TELA'
                ORDER BY criado_em DESC LIMIT 1
            """, (cod_empresa, endpoint))
            r = cur.fetchone()
            tela_nome = r["tela"] if r else None
    finally:
        cur.close()
        conn.close()

    mais = len(linhas) > LIMITE_LINHAS
    linhas = linhas[:LIMITE_LINHAS]
    for l in linhas:
        l["hora_local"] = l["criado_em"] - timedelta(hours=FUSO_HORAS)

    contagem = {}
    for l in linhas:
        contagem[l["tipo"]] = contagem.get(l["tipo"], 0) + 1

    def url_dia(d):
        return url_for("log_uso.consultar", data=d.isoformat(), periodo=periodo,
                       ep=endpoint or None, tipo=tipo or None,
                       usuario=id_usuario or None, de=origem or None)

    return render_template(
        "log_uso.html",
        linhas=linhas, mais=mais, limite=LIMITE_LINHAS, usuarios=usuarios,
        dia=dia, hoje=hoje, periodo=periodo, periodos=PERIODOS,
        endpoint=endpoint, tela_nome=tela_nome, tipo=tipo, tipos=TIPOS,
        id_usuario=id_usuario, contagem=contagem,
        url_anterior=url_dia(dia - timedelta(days=1)) if dia > limite_antigo else None,
        url_seguinte=url_dia(dia + timedelta(days=1)) if dia < hoje else None,
        url_todas_telas=url_for("log_uso.consultar", data=dia.isoformat(), periodo=periodo,
                                tipo=tipo or None, usuario=id_usuario or None,
                                de=origem or None),
        meses=MESES_RETENCAO,
        # sem origem (log aberto direto pelo endereço), volta ao menu principal
        origem=origem,
        url_voltar=origem or url_for("sistema.selecionar_sistema"),
        texto_voltar="← Voltar",
    )
