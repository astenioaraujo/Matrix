from flask import Blueprint, render_template, redirect, url_for, session, flash
from security_helpers import usuario_tem_permissao
from services.pdv_service import empresa_opera_pdv
from services.vendas_ramos_service import ramos_da_empresa

sistema_bp = Blueprint("sistema", __name__)

#-----------------------------------------------
# SELECIONAR SISTEMA
#-----------------------------------------------

@sistema_bp.route("/selecionar_sistema")
def selecionar_sistema():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global == "superusuario":
        pode_operacoes = True
        pode_financeiro = True
        pode_vendas = True
        pode_logistica = True
        pode_suprimentos = True
        pode_industria = True
        pode_configuracoes = True
        pode_compliance = True
        pode_vistorias = True
        pode_rh = True
        pode_performances = True
        pode_treinamentos = True
        pode_usuarios = True
        pode_canivete = True
        pode_projetos = True
        pode_mercado = True
        # a trava da empresa vale inclusive para o superusuário
        pode_pdv = empresa_opera_pdv(cod_empresa)
    else:
        pode_operacoes = usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", "MENU")
        pode_financeiro = usuario_tem_permissao(id_usuario, cod_empresa, "FINANCEIRO", "MENU")
        pode_vendas = usuario_tem_permissao(id_usuario, cod_empresa, "VENDAS", "MENU")
        pode_logistica = usuario_tem_permissao(id_usuario, cod_empresa, "LOGISTICA", "MENU")
        pode_suprimentos = usuario_tem_permissao(id_usuario, cod_empresa, "SUPRIMENTOS", "MENU")
        pode_industria = usuario_tem_permissao(id_usuario, cod_empresa, "INDUSTRIA", "MENU")
        pode_configuracoes = usuario_tem_permissao(id_usuario, cod_empresa, "CONFIGURACOES", "MENU")
        pode_compliance = usuario_tem_permissao(id_usuario, cod_empresa, "COMPLIANCE", "MENU")
        pode_vistorias = usuario_tem_permissao(id_usuario, cod_empresa, "VISTORIAS", "MENU")
        pode_rh = usuario_tem_permissao(id_usuario, cod_empresa, "RH", "MENU")
        pode_performances = usuario_tem_permissao(id_usuario, cod_empresa, "PERFORMANCES", "MENU")
        pode_treinamentos = usuario_tem_permissao(id_usuario, cod_empresa, "TREINAMENTOS", "MENU")
        pode_usuarios = usuario_tem_permissao(id_usuario, cod_empresa, "USUARIOS", "MENU")
        pode_canivete = usuario_tem_permissao(id_usuario, cod_empresa, "CANIVETE", "MENU")
        pode_projetos = usuario_tem_permissao(id_usuario, cod_empresa, "PROJETOS", "MENU")
        pode_mercado = usuario_tem_permissao(id_usuario, cod_empresa, "MERCADO", "MENU")
        pode_pdv = (empresa_opera_pdv(cod_empresa)
                    and usuario_tem_permissao(id_usuario, cod_empresa, "PDV", "MENU"))

    # renova a lista dos atalhos de módulo da barra de navegação
    try:
        from services.modulos_service import atualizar_cache_modulos
        atualizar_cache_modulos()
    except Exception:
        pass

    return render_template(
        "selecionar_sistema.html",
        nome_empresa=session.get("nome_empresa"),
        pode_operacoes=pode_operacoes,
        pode_financeiro=pode_financeiro,
        pode_vendas=pode_vendas,
        pode_logistica=pode_logistica,
        pode_suprimentos=pode_suprimentos,
        pode_industria=pode_industria,
        pode_compliance=pode_compliance,
        pode_vistorias=pode_vistorias,
        pode_rh=pode_rh,
        pode_performances=pode_performances,
        pode_treinamentos=pode_treinamentos,
        pode_configuracoes=pode_configuracoes,
        pode_usuarios=pode_usuarios,
        pode_canivete=pode_canivete,
        pode_projetos=pode_projetos,
        pode_mercado=pode_mercado,
        pode_pdv=pode_pdv,
    )


@sistema_bp.route("/entrar_financeiro")
def entrar_financeiro():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global != "superusuario":
        if not usuario_tem_permissao(id_usuario, cod_empresa, "FINANCEIRO", "MENU"):
            flash("Você não tem permissão para acessar o Financeiro.", "error")
            return redirect(url_for("sistema.selecionar_sistema"))

    session["sistema_ativo"] = "financeiro"
    return redirect(url_for("financeiro.menu_empresa"))


@sistema_bp.route("/entrar_vendas")
def entrar_vendas():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global != "superusuario":
        if not usuario_tem_permissao(id_usuario, cod_empresa, "VENDAS", "MENU"):
            flash("Você não tem permissão para acessar Vendas.", "error")
            return redirect(url_for("sistema.selecionar_sistema"))

    session["sistema_ativo"] = "vendas"
    return redirect(url_for("sistema.menu_vendas"))


# Opções de Vendas que são de combustíveis (o menu que existia até 03/12/2026).
# O botão Combustíveis aparece para quem tem qualquer uma delas — nenhuma
# permissão nova: quem já via uma tela continua vendo, um nível abaixo.
OPCOES_VENDAS_COMBUSTIVEIS = [
    "CONSULTAR_PAINEL",
    "IMPORTAR_PAINEL",
    "CONSULTAR_VENDAS_SINTETICAS",
    "CONSULTAR_VENDAS_DIARIAS",
    "IMPORTAR_VENDAS_DIARIAS",
    "INFORMAR_VENDAS_EXTRAS",
    "CONSULTAS",
    "CONSULTA_POR_PRODUTO",
    "RESUMO_VENDAS",
    "MARGEM_UNITARIA",
    "VENDAS_POR_DIA",
    "ANALISE_VENDAS",
    "PARAMETROS",
]

# Eletropostos: o menu abre com qualquer uma destas.
OPCOES_VENDAS_ELETROPOSTOS = [
    "MENU_ELETROPOSTOS",
    "CONSULTAR_ELETROPOSTOS_SINTETICAS",
    "CONSULTAR_ELETROPOSTOS_DIARIAS",
    "IMPORTAR_ELETROPOSTOS",
    "CONFIGURAR_ELETROPOSTOS",
]


# Moda (faturamento da confecção): o menu abre com qualquer uma destas.
OPCOES_VENDAS_MODA = [
    "MENU_MODA",
    "CONSULTAR_MODA_FATURAMENTO",
    "IMPORTAR_MODA_FATURAMENTO",
]


def _permissoes_vendas(opcoes):
    """{opcao: bool} numa consulta só (superusuário: tudo True)."""
    tipo_global = str(session.get("tipo_global") or "").strip().lower()
    if tipo_global == "superusuario":
        return {opcao: True for opcao in opcoes}

    from db import get_connection as _conexao
    conn = _conexao()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT DISTINCT opcao
            FROM usuarios_permissoes
            WHERE id_usuario = %s
              AND cod_empresa = %s
              AND sistema = 'VENDAS'
              AND ativo = TRUE
              AND opcao = ANY(%s)
        """, (session["id_usuario"], str(session["cod_empresa"]).strip(), list(opcoes)))
        tem = {r[0] for r in cur.fetchall()}
    finally:
        cur.close()
        conn.close()
    return {opcao: opcao in tem for opcao in opcoes}


def _barrar_menu_vendas():
    """Redirect se não pode abrir Vendas; None se pode."""
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    tipo_global = str(session.get("tipo_global") or "").strip().lower()
    if tipo_global != "superusuario":
        if not usuario_tem_permissao(session["id_usuario"], str(session["cod_empresa"]).strip(),
                                     "VENDAS", "MENU"):
            flash("Você não tem permissão para acessar o menu de Vendas.", "error")
            return redirect(url_for("sistema.selecionar_sistema"))
    return None


def _portas_vendas():
    """({ramo: bool}, {opcao: bool}): as portas de Vendas abertas para o usuário.

    Abre o ramo que a empresa opera (`vendas_parametros.opera_*`, vale também
    para o superusuário) e em que o usuário tem alguma opção.
    """
    opcoes = {
        "combustiveis": OPCOES_VENDAS_COMBUSTIVEIS,
        "eletropostos": OPCOES_VENDAS_ELETROPOSTOS,
        "moda": OPCOES_VENDAS_MODA,
    }
    opera = ramos_da_empresa(session["cod_empresa"])
    pode = _permissoes_vendas([o for lista in opcoes.values() for o in lista])
    portas = {ramo: opera[ramo] and any(pode[o] for o in lista)
              for ramo, lista in opcoes.items()}
    return portas, pode


def url_voltar_do_ramo():
    """Voltar do menu de um ramo: com uma porta só, o menu de Vendas cairia de
    volta na mesma tela, então vai ao menu principal."""
    portas, _ = _portas_vendas()
    if sum(portas.values()) > 1:
        return url_for("sistema.menu_vendas")
    return url_for("sistema.selecionar_sistema")


@sistema_bp.route("/menu_vendas")
def menu_vendas():
    """Primeiro nível de Vendas: Combustíveis, Eletropostos e Moda."""
    barrar = _barrar_menu_vendas()
    if barrar:
        return barrar

    portas, _ = _portas_vendas()

    # Só uma porta: entra direto nela, sem tela de um botão só.
    endpoints = {
        "combustiveis": "sistema.menu_vendas_combustiveis",
        "eletropostos": "vendas.menu_eletropostos",
        "moda": "vendas.menu_moda",
    }
    abertas = [endpoints[ramo] for ramo, aberta in portas.items() if aberta]
    if len(abertas) == 1:
        return redirect(url_for(abertas[0]))

    return render_template(
        "menu_vendas.html",
        nome_empresa=session.get("nome_empresa"),
        pode_combustiveis=portas["combustiveis"],
        pode_eletropostos=portas["eletropostos"],
        pode_moda=portas["moda"],
        url_voltar=url_for("sistema.selecionar_sistema")
    )


@sistema_bp.route("/menu_vendas/combustiveis")
def menu_vendas_combustiveis():
    barrar = _barrar_menu_vendas()
    if barrar:
        return barrar

    if not ramos_da_empresa(session["cod_empresa"])["combustiveis"]:
        return redirect(url_for("sistema.menu_vendas"))

    _, pode = _portas_vendas()

    return render_template(
        "menu_vendas_combustiveis.html",
        nome_empresa=session.get("nome_empresa"),
        empresa_ativa=session.get("cod_empresa"),
        pode_vendas=pode,
        url_voltar=url_voltar_do_ramo()
    )

@sistema_bp.route("/entrar_configuracoes")
def entrar_configuracoes():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global != "superusuario":
        if not usuario_tem_permissao(id_usuario, cod_empresa, "CONFIGURACOES", "MENU"):
            flash("Você não tem permissão para acessar Configurações.", "error")
            return redirect(url_for("sistema.selecionar_sistema"))

    session["sistema_ativo"] = "configuracoes"
    return redirect(url_for("configuracoes.menu_configuracoes"))