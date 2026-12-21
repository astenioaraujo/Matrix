"""Log de uso do Matrix: login, telas abertas e ações, por empresa.

Tabela `log_uso` (migrations/criar_log_uso.sql). O desenho foi decidido pelo
volume: ~3 mil linhas por dia útil, ~125 MB em 6 meses.

Como grava, sem custo por clique:
- `montar_registro` roda no after_request, só em memória: decide se a
  requisição vira linha e monta o texto. Não toca no banco.
- `gravar_pendentes` roda no teardown, ANTES do teardown que fecha a conexão
  da requisição (app.py). Usa a conexão que a requisição já abriu (abrir uma
  nova custaria ~600 ms) e grava por COPY, que é um comando de texto fixo —
  nada de INSERT com lista variável, que incha o pg_stat_statements (incidente
  de Disk IO, ver CLAUDE.md). Requisição sem conexão aberta deixa a linha na
  fila em memória para a próxima que tiver.
- Antes de gravar, faz rollback: é o que o teardown faria de qualquer jeito
  com transação pendente, e impede que o commit do log grave por acidente o
  que a rota deixou sem commit.

Gravações automáticas (Conferir Caixas, Medições, Saldos gravam a cada
campo) viram UMA linha por usuário × ação a cada 5 minutos. Exclusão e
importação nunca são juntadas.

Expurgo de 6 meses sem rotina em segundo plano: a primeira gravação do dia,
em cada processo, apaga o que passou do prazo; a consulta também só lê os
últimos 6 meses. Falha no log nunca derruba a tela.
"""

import re
import threading
import time
from datetime import date, datetime

COLUNAS = (
    "cod_empresa", "id_usuario", "nome_usuario", "tipo",
    "endpoint", "tela", "resumo", "criado_em",
)

MESES_RETENCAO = 6
JANELA_ACAO_SEGUNDOS = 300        # gravações automáticas: 1 linha a cada 5 min
JANELA_TELA_SEGUNDOS = 10         # F5 / clique duplo na mesma tela
LIMITE_FILA = 500                 # fila em memória, se faltar conexão
TAM_RESUMO = 300
TAM_TELA = 120
TAM_VALOR = 40

METODOS_ACAO = ("POST", "PUT", "PATCH", "DELETE")

# Parâmetros que dizem "onde" a ação foi feita: entram no resumo.
_RE_CHAVE_UTIL = re.compile(
    r"(filial|data|ano|mes|^id|_id|id_|area|cod_|produto|conta|numero|"
    r"situacao|estagio|status|tipo|ciclo|origem|parte|de$|ate$|periodo)",
    re.I,
)
# Nunca vão para o log, por mais que o nome case acima.
_RE_CHAVE_SECRETA = re.compile(r"(senha|password|token|hash|secret|chave_api)", re.I)
# O título da tela: a <div class="pagina-titulo"> (padrão de quase todas) ou o
# primeiro <h1>/<h2>.
_RE_TITULO = re.compile(
    r'<div[^>]*class="[^"]*\bpagina-titulo\b[^"]*"[^>]*>(.*?)</div>'
    r"|<h[12][^>]*>(.*?)</h[12]>",
    re.I | re.S,
)
_RE_TAG = re.compile(r"<[^>]+>")

_lock = threading.Lock()
_fila = []
_ultima_acao = {}          # (usuario, empresa, endpoint) -> time.time()
_titulos = {}              # endpoint -> título da tela, aprendido ao abri-la
_ultimo_expurgo = None


def _txt(valor, tamanho):
    if valor is None:
        return None
    valor = re.sub(r"\s+", " ", str(valor)).strip()
    return valor[:tamanho] if valor else None


def _titulo_da_pagina(response):
    """O nome que o usuário vê no alto da tela."""
    try:
        if response.direct_passthrough or response.is_streamed:
            return None
        html = response.get_data(as_text=True)
    except Exception:
        return None
    achado = _RE_TITULO.search(html[:60000])
    if not achado:
        return None
    titulo = _RE_TAG.sub("", achado.group(1) or achado.group(2) or "")
    titulo = re.sub(r"&nbsp;|&amp;", " ", titulo)
    return _txt(titulo, TAM_TELA)


def _parametros(dados, so_uteis):
    partes = []
    for chave, valor in (dados or {}).items():
        if not isinstance(chave, str) or _RE_CHAVE_SECRETA.search(chave):
            continue
        if so_uteis and not _RE_CHAVE_UTIL.search(chave):
            continue
        if isinstance(valor, (list, tuple)):
            valor = ",".join(str(v) for v in valor[:5])
        elif isinstance(valor, dict):
            continue
        valor = _txt(valor, TAM_VALOR)
        if valor:
            partes.append(f"{chave}={valor}")
        if len(partes) >= 8:
            break
    return ", ".join(partes)


def _endpoint_da_tela(request):
    """A tela de onde veio a ação (pelo Referer), para o "L" daquela tela
    mostrar também as gravações que ela fez por API."""
    from flask import current_app

    referer = request.referrer or ""
    if not referer or request.host not in referer:
        return None
    caminho = referer.split(request.host, 1)[1].split("?", 1)[0] or "/"
    try:
        endpoint, _args = current_app.url_map.bind("").match(caminho, method="GET")
        return endpoint
    except Exception:
        return None


def _verbo(endpoint, metodo):
    nome = (endpoint or "").lower()
    if metodo == "DELETE" or "exclu" in nome or "apagar" in nome or "remover" in nome:
        return "Excluiu", False
    if "importa" in nome:
        return "Importou", False
    return "Gravou", True       # gravação comum: pode ser juntada em 5 min


def montar_registro(request, response, session):
    """Decide, só em memória, se a requisição vira linha de log."""
    endpoint = request.endpoint
    if not endpoint or endpoint == "static" or endpoint.startswith("log_uso."):
        return None
    id_usuario = session.get("id_usuario")
    if not id_usuario:
        return None
    if response.status_code >= 400:
        return None

    metodo = request.method
    cod_empresa = str(session.get("cod_empresa") or "").strip()
    nome = _txt(session.get("nome_usuario"), 80)
    agora = time.time()

    def registro(tipo, endpoint_tela, tela, resumo):
        return {
            "cod_empresa": cod_empresa, "id_usuario": id_usuario,
            "nome_usuario": nome, "tipo": tipo,
            "endpoint": _txt(endpoint_tela, 80), "tela": _txt(tela, TAM_TELA),
            "resumo": _txt(resumo, TAM_RESUMO),
            "criado_em": datetime.utcnow(),     # o banco grava now() em UTC
        }

    # ---- login e troca de empresa ---------------------------------------
    if endpoint == "auth.index" and metodo == "POST":
        if response.status_code != 302:
            return None             # senha errada etc.: não entrou
        if not cod_empresa:
            # várias empresas: o login é registrado na empresa que escolher
            session["_log_login_pendente"] = True
            return None
        return registro("LOGIN", endpoint, "Login", "Entrou no sistema")

    if endpoint in ("auth.escolher_empresa", "auth.trocar_empresa_direto"):
        if response.status_code != 302 or not cod_empresa:
            return None
        if metodo == "GET" and endpoint == "auth.escolher_empresa":
            return None
        if session.pop("_log_login_pendente", None):
            return registro("LOGIN", endpoint, "Login", "Entrou no sistema")
        return registro("EMPRESA", endpoint, "Troca de empresa",
                        f"Entrou na empresa {session.get('nome_empresa') or cod_empresa}")

    if not cod_empresa:
        return None

    # ---- tela aberta ------------------------------------------------------
    if metodo == "GET":
        if response.status_code != 200 or response.mimetype != "text/html":
            return None
        chave = (id_usuario, cod_empresa, "TELA", endpoint)
        with _lock:
            if agora - _ultima_acao.get(chave, 0) < JANELA_TELA_SEGUNDOS:
                return None
            _ultima_acao[chave] = agora
        titulo = _titulo_da_pagina(response)
        if titulo:
            _titulos[endpoint] = titulo
        params = _parametros(request.args.to_dict(flat=True), so_uteis=False)
        return registro("TELA", endpoint, titulo or endpoint,
                        "Abriu" + (f" ({params})" if params else ""))

    # ---- ação: gravação, exclusão, importação ----------------------------
    if metodo not in METODOS_ACAO:
        return None
    verbo, juntavel = _verbo(endpoint, metodo)
    if juntavel:
        chave = (id_usuario, cod_empresa, "ACAO", endpoint)
        with _lock:
            if agora - _ultima_acao.get(chave, 0) < JANELA_ACAO_SEGUNDOS:
                return None
            _ultima_acao[chave] = agora

    dados = {}
    dados.update(request.view_args or {})
    try:
        dados.update(request.form.to_dict(flat=True))
    except Exception:
        pass
    corpo = request.get_json(silent=True) if request.is_json else None
    if isinstance(corpo, dict):
        dados.update(corpo)
    params = _parametros(dados, so_uteis=True)
    arquivos = [f.filename for f in request.files.values() if f and f.filename][:3]

    acao = endpoint.split(".")[-1].replace("_", " ")
    resumo = f"{verbo}: {acao}"
    if params:
        resumo += f" ({params})"
    if arquivos:
        resumo += " arquivo " + ", ".join(arquivos)
    if juntavel:
        resumo += " (e seguintes por 5 min)"

    tela_endpoint = _endpoint_da_tela(request) or endpoint
    return registro("ACAO", tela_endpoint, _titulos.get(tela_endpoint) or tela_endpoint, resumo)


def enfileirar(reg):
    if not reg:
        return
    with _lock:
        if len(_fila) < LIMITE_FILA:
            _fila.append(reg)
        if len(_ultima_acao) > 5000:        # não crescer para sempre
            _ultima_acao.clear()


def _expurgar_se_preciso(cur):
    global _ultimo_expurgo
    hoje = date.today()
    if _ultimo_expurgo == hoje:
        return
    cur.execute(
        "DELETE FROM log_uso WHERE criado_em < now() - make_interval(months => %s)",
        (MESES_RETENCAO,),
    )
    _ultimo_expurgo = hoje


def gravar_pendentes(_exc=None):
    """Teardown: grava a fila pela conexão da requisição, se houver uma."""
    with _lock:
        if not _fila:
            return
    try:
        from flask import g
        conexao = getattr(g, "_conexao_matrx", None)
    except Exception:
        return
    if conexao is None or conexao._real.closed:
        return      # fica na fila para a próxima requisição com conexão

    with _lock:
        lote = list(_fila)
        _fila.clear()

    from db import copiar_linhas
    real = conexao._real
    try:
        real.rollback()     # o mesmo que o teardown faria com o pendente
        cur = real.cursor()
        try:
            copiar_linhas(cur, "log_uso", COLUNAS,
                          [tuple(r[c] for c in COLUNAS) for r in lote])
            _expurgar_se_preciso(cur)
        finally:
            cur.close()
        real.commit()
    except Exception:
        try:
            real.rollback()
        except Exception:
            pass
