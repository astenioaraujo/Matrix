import os
import sys

# 🔥 GARANTE QUE O PYTHON ENXERGUE A RAIZ DO PROJETO
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from flask import Flask
from werkzeug.middleware.proxy_fix import ProxyFix

from routes.auth_routes import auth_bp
from routes.sistema_routes import sistema_bp
from routes.financeiro_routes import financeiro_bp
from routes.operacoes_routes import operacoes_bp
from routes.importacoes_routes import importacoes_bp
from routes.relatorios_routes import relatorios_bp
from routes.vendas_routes import vendas_bp
from routes.configuracoes_routes import configuracoes_bp
from routes.usuarios_routes import usuarios_bp
from routes.compliance_routes import compliance_bp
from routes.vistorias_routes import vistorias_bp
from routes.rh_routes import rh_bp
from routes.performances_routes import performances_bp
from routes.treinamentos_routes import treinamentos_bp
from routes.canivete_routes import canivete_bp
from routes.projetos_routes import projetos_bp
from routes.mercado_routes import mercado_bp
from routes.pdv_routes import pdv_bp
from routes.classes_routes import classes_bp
from routes.logistica_routes import logistica_bp
from routes.suprimentos_routes import suprimentos_bp
from routes.industria_routes import industria_bp


def formatar_numero_br(valor):
    try:
        return f"{float(valor):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except:
        return "0,00"

app = Flask(__name__)
app.secret_key = "matrix2026"
# HTTPS / PROXY / COOKIES
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)

if not app.debug:
    app.config["SESSION_COOKIE_SECURE"] = True

app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

app.jinja_env.filters['br'] = formatar_numero_br


# Sigla escolhida pelo cliente quando a regra automática não serve
# (chave = nome fantasia em maiúsculas). MUB daria "MB".
SIGLAS_EMPRESA_FIXAS = {"MUB": "MU"}


def sigla_empresa(nome):
    """Duas letras para o ícone de troca de empresa, a partir do nome fantasia.

    Primeiro caractere + o seguinte: outro dígito se o primeiro for dígito
    (30 Set → 30), senão a próxima consoante (Lucena → LC, Vilela → VL,
    Inovai → IN, O Closet → OC). Exceções em SIGLAS_EMPRESA_FIXAS.
    """
    import unicodedata

    fixa = SIGLAS_EMPRESA_FIXAS.get(str(nome or "").strip().upper())
    if fixa:
        return fixa

    texto = "".join(
        c for c in unicodedata.normalize("NFD", str(nome or ""))
        if unicodedata.category(c) != "Mn"
    )
    texto = "".join(c for c in texto if c.isalnum())

    if not texto:
        return "?"

    primeiro = texto[0]
    resto = texto[1:]

    if primeiro.isdigit():
        seguinte = next((c for c in resto if c.isdigit()), "")
    else:
        seguinte = next(
            (c for c in resto if c.isalpha() and c.upper() not in "AEIOU"), ""
        )

    return (primeiro + seguinte).upper()


app.jinja_env.filters['sigla_empresa'] = sigla_empresa

# atalhos de módulo da barra de navegação (components/nav.html)
from services.modulos_service import atalhos_modulos
app.jinja_env.globals['atalhos_modulos'] = atalhos_modulos

# REGISTRO DOS BLUEPRINTS
app.register_blueprint(auth_bp)
app.register_blueprint(sistema_bp)
app.register_blueprint(financeiro_bp)
app.register_blueprint(operacoes_bp, url_prefix="/operacoes")
app.register_blueprint(importacoes_bp)
app.register_blueprint(relatorios_bp)
app.register_blueprint(vendas_bp)
app.register_blueprint(configuracoes_bp)
app.register_blueprint(usuarios_bp)
app.register_blueprint(compliance_bp, url_prefix="/compliance")
app.register_blueprint(vistorias_bp, url_prefix="/vistorias")
app.register_blueprint(rh_bp, url_prefix="/rh")
app.register_blueprint(performances_bp, url_prefix="/performances")
app.register_blueprint(treinamentos_bp)
app.register_blueprint(canivete_bp)
app.register_blueprint(projetos_bp)
app.register_blueprint(mercado_bp)
app.register_blueprint(pdv_bp)
app.register_blueprint(classes_bp)
app.register_blueprint(logistica_bp)
app.register_blueprint(suprimentos_bp)
app.register_blueprint(industria_bp)
from routes.log_uso_routes import log_uso_bp
app.register_blueprint(log_uso_bp)


from db import fechar_conexao_da_requisicao

# Fecha, ao fim de cada requisição, a conexão compartilhada que get_connection()
# entrega a todos os chamadores. Sem isto ela ficaria aberta.
app.teardown_appcontext(fechar_conexao_da_requisicao)

# Log de uso (services/log_uso_service.py). O teardown abaixo é registrado
# DEPOIS do que fecha a conexão, e o Flask roda os teardowns em ordem
# inversa: ele grava o log usando a conexão da requisição antes de ela fechar.
from services.log_uso_service import (
    montar_registro as _log_montar,
    enfileirar as _log_enfileirar,
    gravar_pendentes as _log_gravar,
)
app.teardown_appcontext(_log_gravar)


@app.after_request
def _registrar_log_uso(response):
    from flask import request, session
    try:
        _log_enfileirar(_log_montar(request, response, session))
    except Exception:
        pass
    return response


@app.before_request
def _barrar_empresa_arquivada():
    """
    O login já não oferece empresa arquivada, mas uma sessão aberta antes do
    arquivamento ainda carrega a empresa na lista e talvez como empresa atual.
    Aqui ela sai da sessão, e quem estava dentro dela volta ao seletor.
    """
    from flask import session, request, redirect, url_for, flash

    if not session.get("id_usuario") or request.endpoint in (None, "static"):
        return None

    try:
        from services.empresas_service import codigos_arquivados
        arquivadas = codigos_arquivados()
    except Exception:
        return None
    if not arquivadas:
        return None

    disponiveis = session.get("empresas_disponiveis") or []
    filtradas = [e for e in disponiveis if e.get("cod_empresa") not in arquivadas]
    if len(filtradas) != len(disponiveis):
        session["empresas_disponiveis"] = filtradas
    atalhos = session.get("atalhos_empresas") or []
    if any(c in arquivadas for c in atalhos):
        session["atalhos_empresas"] = [c for c in atalhos if c not in arquivadas]

    atual = str(session.get("cod_empresa") or "").strip()
    if atual and atual in arquivadas:
        session.pop("cod_empresa", None)
        session.pop("nome_empresa", None)
        session.pop("perfil_empresa", None)
        if not filtradas:
            session.clear()
            flash("A empresa foi arquivada e não está mais disponível.", "error")
            return redirect(url_for("auth.index"))
        flash("A empresa foi arquivada e não está mais disponível.", "error")
        return redirect(url_for("auth.escolher_empresa"))

    return None


@app.context_processor
def _injetar_atalhos_topo():
    """
    Disponibiliza `pode_atalho_financas` e `pode_atalho_agenda` para toda
    página que estende base.html, para os ícones de atalho da barra superior.
    """
    from flask import session

    id_usuario = session.get("id_usuario")
    cod_empresa = session.get("cod_empresa")
    if not id_usuario or not cod_empresa:
        return {
            "pode_atalho_agenda": False,
            "pode_atalho_financas": False,
            "pode_ver_log": False,
        }

    if str(session.get("tipo_global") or "").strip().lower() == "superusuario":
        return {
            "pode_atalho_agenda": True,
            "pode_atalho_financas": True,
            "pode_ver_log": True,
        }

    cod_empresa = str(cod_empresa).strip()

    # Isto roda em TODA página que estende o base.html. Consultar o banco a
    # cada render custava ~100 ms para decidir se aparece um ícone na barra.
    # Fica guardado na sessão, amarrado ao usuário e à empresa: trocar de
    # empresa refaz a checagem. Todas as permissões saem de UMA consulta só,
    # então cada ícone novo não acrescenta nada ao tempo de carga. O acesso em
    # si continua sendo verificado nas rotas — aqui é só a exibição do atalho.
    cache = session.get("_atalhos_topo")
    if isinstance(cache, list) and len(cache) == 5:
        u_cache, e_cache, agenda_cache, financas_cache, log_cache = cache
        if u_cache == id_usuario and e_cache == cod_empresa:
            return {
                "pode_atalho_agenda": agenda_cache,
                "pode_atalho_financas": financas_cache,
                "pode_ver_log": log_cache,
            }

    pode_agenda = False
    pode_financas = False
    pode_log = False
    try:
        from db import get_connection
        cur = get_connection().cursor()
        try:
            cur.execute("""
                SELECT sistema, opcao
                FROM usuarios_permissoes
                WHERE id_usuario = %s
                  AND cod_empresa = %s
                  AND ativo = TRUE
                  AND (
                        (sistema = 'CANIVETE'
                         AND opcao IN ('MENU', 'AGENDA', 'FINANCAS_PESSOAIS_MENU'))
                     OR (sistema = 'CONFIGURACOES' AND opcao = 'LOG_USO')
                  )
            """, (id_usuario, cod_empresa))
            liberadas = {(r[0], r[1]) for r in cur.fetchall()}
        finally:
            cur.close()
        pode_agenda = ("CANIVETE", "AGENDA") in liberadas
        # o atalho entra no Canivete Suíço, então exige acesso ao módulo
        # além do acesso à própria tela de Finanças Pessoais
        pode_financas = (
            ("CANIVETE", "MENU") in liberadas
            and ("CANIVETE", "FINANCAS_PESSOAIS_MENU") in liberadas
        )
        pode_log = ("CONFIGURACOES", "LOG_USO") in liberadas
    except Exception:
        pass

    session.pop("_atalho_agenda", None)   # cache antigo, só da agenda
    session["_atalhos_topo"] = [
        id_usuario, cod_empresa, pode_agenda, pode_financas, pode_log,
    ]
    return {
        "pode_atalho_agenda": pode_agenda,
        "pode_atalho_financas": pode_financas,
        "pode_ver_log": pode_log,
    }


if __name__ == "__main__":
    app.run(debug=True, port=5001)