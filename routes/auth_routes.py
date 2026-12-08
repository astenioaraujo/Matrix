from flask import Blueprint, render_template, request, redirect, url_for, session, flash
from werkzeug.security import check_password_hash, generate_password_hash
from psycopg2.extras import RealDictCursor
from db import get_connection

auth_bp = Blueprint("auth", __name__)


def _carregar_atalhos_empresas(cur, id_usuario):
    """Empresas que o usuário marcou para aparecer como ícone no topo.

    Lista vazia quer dizer "não configurou nada" — a barra mostra todas.
    """
    cur.execute("""
        SELECT cod_empresa
        FROM usuarios_atalhos_empresas
        WHERE id_usuario = %s
          AND NOT EXISTS (
              SELECT 1 FROM empresas e
              WHERE e.cod_empresa = usuarios_atalhos_empresas.cod_empresa
                AND e.arquivada
          )
    """, (id_usuario,))
    return [str(r["cod_empresa"]).strip() for r in cur.fetchall()]



def _empresas_do_usuario(cur, id_usuario, tipo_global):
    """Empresas que o usuário pode abrir (arquivadas nunca entram).

    Superusuário enxerga todas; os demais, as de `usuarios_empresas`.
    `cur` precisa ser RealDictCursor.
    """
    if (tipo_global or "").lower() == "superusuario":
        cur.execute("""
            SELECT cod_empresa, nome_fantasia, 'admin' AS perfil_empresa
            FROM empresas
            WHERE NOT arquivada
            ORDER BY cod_empresa
        """)
    else:
        cur.execute("""
            SELECT e.cod_empresa, e.nome_fantasia, ue.perfil_empresa
            FROM usuarios_empresas ue
            JOIN empresas e
              ON e.cod_empresa = ue.cod_empresa
            WHERE ue.id_usuario = %s
              AND ue.ativo = TRUE
              AND NOT e.arquivada
            ORDER BY e.cod_empresa
        """, (id_usuario,))
    return [
        {
            "cod_empresa": str(e["cod_empresa"]).strip(),
            "nome_fantasia": e["nome_fantasia"],
            "perfil_empresa": e["perfil_empresa"],
        }
        for e in cur.fetchall()
    ]


@auth_bp.route("/", methods=["GET", "POST"])
def index():
    if request.method == "POST":
        email = (request.form.get("email") or "").strip().lower()
        senha = request.form.get("senha") or ""

        conn = get_connection()
        cur = conn.cursor(cursor_factory=RealDictCursor)

        try:
            cur.execute("""
                SELECT id_usuario, nome, email, senha_hash, tipo_global, ativo
                FROM usuarios
                WHERE LOWER(email) = %s
            """, (email,))
            usuario = cur.fetchone()

            if not usuario:
                flash("Usuário não encontrado.", "error")
                return render_template("login.html")

            if not usuario["ativo"]:
                flash("Usuário inativo.", "error")
                return render_template("login.html")

            if not check_password_hash(usuario["senha_hash"], senha):
                flash("Senha inválida.", "error")
                return render_template("login.html")

            session.clear()
            session["id_usuario"] = usuario["id_usuario"]
            session["nome_usuario"] = usuario["nome"]
            session["email_usuario"] = usuario["email"]
            session["tipo_global"] = usuario["tipo_global"]

            session["empresas_disponiveis"] = _empresas_do_usuario(
                cur, usuario["id_usuario"], usuario["tipo_global"]
            )

            if not session["empresas_disponiveis"]:
                flash("Usuário sem empresa vinculada.", "error")
                session.clear()
                return render_template("login.html")

            session["atalhos_empresas"] = _carregar_atalhos_empresas(
                cur, usuario["id_usuario"]
            )

            if len(session["empresas_disponiveis"]) == 1:
                empresa = session["empresas_disponiveis"][0]
                session["cod_empresa"] = empresa["cod_empresa"]
                session["nome_empresa"] = empresa["nome_fantasia"]
                session["perfil_empresa"] = empresa["perfil_empresa"]
                return redirect(url_for("sistema.selecionar_sistema"))

            return redirect(url_for("auth.escolher_empresa"))

        finally:
            cur.close()
            conn.close()

    return render_template("login.html")


@auth_bp.route("/escolher_empresa", methods=["GET", "POST"])
def escolher_empresa():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    # Relida do banco a cada abertura: a lista guardada no login não via
    # empresa criada ou arquivada depois (a MUB, EMP015, só aparecia após
    # sair e entrar de novo).
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        empresas = _empresas_do_usuario(cur, session["id_usuario"], session.get("tipo_global"))
        session["atalhos_empresas"] = _carregar_atalhos_empresas(cur, session["id_usuario"])
    finally:
        cur.close()
        conn.close()
    session["empresas_disponiveis"] = empresas

    if not empresas:
        flash("Nenhuma empresa disponível para este usuário.", "error")
        return redirect(url_for("auth.logout"))

    if request.method == "POST":
        cod = (request.form.get("cod_empresa") or "").strip()

        empresa = next((e for e in empresas if e["cod_empresa"] == cod), None)

        if not empresa:
            flash("Empresa inválida.", "error")
            return render_template("escolher_empresa.html", empresas=empresas,
                                   atalhos=session.get("atalhos_empresas") or [])

        session["cod_empresa"] = empresa["cod_empresa"]
        session["nome_empresa"] = empresa["nome_fantasia"]
        session["perfil_empresa"] = empresa["perfil_empresa"]

        return redirect(url_for("sistema.selecionar_sistema"))

    return render_template("escolher_empresa.html", empresas=empresas,
                                   atalhos=session.get("atalhos_empresas") or [])


@auth_bp.route("/atalhos_empresas", methods=["POST"])
def salvar_atalhos_empresas():
    """Grava quais empresas o usuário quer como ícone na barra do topo."""
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    disponiveis = {e["cod_empresa"] for e in session.get("empresas_disponiveis", [])}

    # Só entra o que o usuário realmente pode acessar: a lista vem do formulário.
    escolhidas = [c.strip() for c in request.form.getlist("atalho") if c.strip() in disponiveis]

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute(
            "DELETE FROM usuarios_atalhos_empresas WHERE id_usuario = %s",
            (id_usuario,),
        )
        for cod in escolhidas:
            cur.execute("""
                INSERT INTO usuarios_atalhos_empresas (id_usuario, cod_empresa)
                VALUES (%s, %s)
            """, (id_usuario, cod))
        conn.commit()
    finally:
        cur.close()
        conn.close()

    session["atalhos_empresas"] = escolhidas
    flash("Atalhos de empresa atualizados.", "sucesso")

    # Volta com o painel fechado: salvou, acabou a configuração.
    return redirect(url_for("auth.escolher_empresa"))


@auth_bp.route("/trocar_empresa")
def trocar_empresa():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    session.pop("cod_empresa", None)
    session.pop("nome_empresa", None)
    session.pop("perfil_empresa", None)

    return redirect(url_for("auth.escolher_empresa"))


@auth_bp.route("/trocar_empresa/<cod>")
def trocar_empresa_direto(cod):
    """Troca direta pelos atalhos do topo, sem passar pelo seletor."""
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    empresas = session.get("empresas_disponiveis", [])
    empresa = next((e for e in empresas if e["cod_empresa"] == (cod or "").strip()), None)

    if not empresa:
        flash("Empresa inválida.", "error")
        return redirect(url_for("auth.escolher_empresa"))

    session["cod_empresa"] = empresa["cod_empresa"]
    session["nome_empresa"] = empresa["nome_fantasia"]
    session["perfil_empresa"] = empresa["perfil_empresa"]

    return redirect(url_for("sistema.selecionar_sistema"))


@auth_bp.route("/empresas_arquivadas")
def empresas_arquivadas():
    """Só para o superusuário: quais empresas estão arquivadas.

    É uma lista, não um ponto de entrada — arquivar/desarquivar é feito no
    banco, e a empresa arquivada não abre nem para o superusuário.
    """
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))
    if str(session.get("tipo_global") or "").strip().lower() != "superusuario":
        flash("Acesso restrito ao superusuário.", "error")
        return redirect(url_for("auth.escolher_empresa"))

    from services.empresas_service import empresas_arquivadas as listar
    return render_template("empresas_arquivadas.html", empresas=listar())


TAMANHO_MINIMO_SENHA = 6


@auth_bp.route("/minha_senha", methods=["GET", "POST"])
def minha_senha():
    """Qualquer usuário logado troca a própria senha.

    A tela de Usuários só mostra quem tem vínculo com a empresa aberta
    (`usuarios_empresas`), e o superusuário normalmente não tem — sem esta
    tela a senha dele só mudava direto no banco. Pede a senha atual: a
    sessão aberta num computador esquecido não basta para trocá-la.
    """
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    url_voltar = (url_for("sistema.selecionar_sistema") if session.get("cod_empresa")
                  else url_for("auth.escolher_empresa"))

    def tela():
        return render_template("minha_senha.html", url_voltar=url_voltar)

    if request.method == "GET":
        return tela()

    atual = request.form.get("senha_atual") or ""
    nova = request.form.get("senha_nova") or ""
    confirmacao = request.form.get("senha_confirmacao") or ""

    if not atual or not nova or not confirmacao:
        flash("Preencha os três campos.", "error")
        return tela()
    if nova != confirmacao:
        flash("A confirmação não confere com a nova senha.", "error")
        return tela()
    if len(nova) < TAMANHO_MINIMO_SENHA:
        flash(f"A nova senha precisa ter pelo menos {TAMANHO_MINIMO_SENHA} caracteres.", "error")
        return tela()
    if nova != nova.strip():
        # O login compara a senha como foi digitada; espaço nas pontas é quase
        # sempre engano e trancaria o usuário do lado de fora.
        flash("A nova senha não pode começar nem terminar com espaço.", "error")
        return tela()
    if nova == atual:
        flash("A nova senha é igual à atual.", "error")
        return tela()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT senha_hash, ativo
            FROM usuarios
            WHERE id_usuario = %s
            FOR UPDATE
        """, (session["id_usuario"],))
        usuario = cur.fetchone()

        if not usuario or not usuario["ativo"]:
            conn.rollback()
            session.clear()
            return redirect(url_for("auth.index"))

        if not check_password_hash(usuario["senha_hash"], atual):
            conn.rollback()
            flash("A senha atual não confere.", "error")
            return tela()

        cur.execute("""
            UPDATE usuarios
               SET senha_hash = %s
             WHERE id_usuario = %s
        """, (generate_password_hash(nova), session["id_usuario"]))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    flash("Senha alterada. Use a nova senha no próximo login.", "success")
    return tela()


@auth_bp.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("auth.index"))