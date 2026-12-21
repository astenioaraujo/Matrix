"""
Trava de permissão das telas do Financeiro e das Importações.

Os menus já escondiam o botão de quem não tem a permissão, mas várias rotas
conferiam só a sessão: digitando o endereço, qualquer usuário logado entrava —
inclusive em Exclusões e na transferência das Importações (18/12/2026).

Aqui fica a permissão que cada endpoint exige (sistema FINANCEIRO); basta UMA
da lista. É a mesma que o menu usa para mostrar o botão. Rota nova do
Financeiro entra aqui OU usa @permissao_obrigatoria / a sua própria checagem.
"""
from flask import flash, jsonify, redirect, request, session, url_for

from db import get_connection

_CADASTROS = ("CADASTROS",)
_IMPORTACOES = ("IMPORTACOES",)

# Telas que mostram ou alimentam a janela de detalhamento do fluxo de caixa
_TELAS_DO_FLUXO = (
    "MENU_FLUXO_CAIXA", "MATRICIAL", "MATRICIAL_ANUAL", "MATRICIAL_DETALHADO",
    "VARIACOES", "RESULTADO_MB", "RESULTADO_MB_ANUAL",
)

PERMISSOES_POR_ENDPOINT = {
    # menu (traz o painel do fluxo de caixa) e cadastros
    "financeiro.menu_empresa": ("MENU",),
    "financeiro.menu_cadastros": _CADASTROS,
    "financeiro.cadastrar_filiais": _CADASTROS,
    "financeiro.grupos_gerenciais": _CADASTROS,
    "financeiro.contas_gerenciais": _CADASTROS,
    "financeiro.classificacoes_automaticas": _CADASTROS,
    "financeiro.reclassificacoes_lancamentos": _CADASTROS,

    # fluxo de caixa
    "financeiro.matricial": ("MATRICIAL",),
    "financeiro.matricial_anual": ("MATRICIAL_ANUAL",),
    "financeiro.dados_detalhados": ("MATRICIAL_DETALHADO",),
    "financeiro.api_matricial_detalhamento": _TELAS_DO_FLUXO,
    "financeiro.fluxo_caixa_projetado": ("MENU_FLUXO_CAIXA",),
    "financeiro.api_marcar_conta_projecao": ("MENU_FLUXO_CAIXA",),
    "financeiro.resultado_mb": ("RESULTADO_MB",),
    "financeiro.resultado_mb_anual": ("RESULTADO_MB_ANUAL",),
    "financeiro.margem_bruta": ("MARGEM_BRUTA",),
    "financeiro.listar_lancamentos": ("LANCAMENTOS",),
    "financeiro.atualizar_lancamento": ("LANCAMENTOS",),
    "financeiro.exclusoes": ("EXCLUSOES",),

    # contas a receber
    "financeiro.cr_fiado": ("FIADO_IMPORTAR",),
    "financeiro.cr_importar_fiado": ("FIADO_IMPORTAR",),
    "financeiro.cr_consultas": ("FIADO_CONSULTAR",),
    "financeiro.cr_variacoes": ("FIADO_VARIACOES",),
    "financeiro.cr_por_filial": ("FIADO_POR_FILIAL",),
    "financeiro.cr_por_filial_cliente": ("FIADO_POR_FILIAL_CLIENTE",),
    "financeiro.cr_por_cliente": ("FIADO_POR_CLIENTE",),
    "financeiro.cartoes_importar": ("CARTOES_IMPORTAR",),
    "financeiro.cartoes_consultar": ("CARTOES_CONSULTAR",),
    "financeiro.cartoes_variacoes": ("CARTOES_VARIACOES",),

    # leituras de Conferir Caixas
    "financeiro.api_caixas_detalhe_item": ("ATUALIZAR_CAIXAS",),
    "financeiro.api_caixas_conferencia_portal": ("ATUALIZAR_CAIXAS",),
}


def permissoes_exigidas(endpoint):
    """Opções aceitas para o endpoint, ou None se ele não é tratado aqui."""
    if (endpoint or "").startswith("importacoes."):
        return _IMPORTACOES
    return PERMISSOES_POR_ENDPOINT.get(endpoint)


def _resposta_de_tela():
    """Falso quando quem chamou foi o JavaScript da página (espera JSON)."""
    return not (
        "/api/" in request.path
        or request.headers.get("X-Requested-With") == "XMLHttpRequest"
        or request.headers.get("Sec-Fetch-Dest") == "empty"
        or request.is_json
    )


def barrar_sem_permissao():
    """before_request dos blueprints do Financeiro e das Importações."""
    opcoes = permissoes_exigidas(request.endpoint)
    if not opcoes:
        return None

    if "id_usuario" not in session or "cod_empresa" not in session:
        if _resposta_de_tela():
            return redirect(url_for("auth.index"))
        return jsonify({"ok": False, "erro": "Sessão expirada."}), 401

    if session.get("tipo_global") == "superusuario":
        return None

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT 1
            FROM usuarios_permissoes
            WHERE id_usuario = %s
              AND cod_empresa = %s
              AND sistema = 'FINANCEIRO'
              AND opcao = ANY(%s)
              AND ativo = TRUE
            LIMIT 1
        """, (session["id_usuario"], str(session["cod_empresa"]).strip(), list(opcoes)))
        liberado = cur.fetchone() is not None
    finally:
        cur.close()
        conn.close()

    if liberado:
        return None

    mensagem = "Você não tem permissão para acessar esta opção."
    if _resposta_de_tela():
        flash(mensagem, "error")
        return redirect(url_for("sistema.selecionar_sistema"))
    return jsonify({"ok": False, "erro": mensagem}), 403
