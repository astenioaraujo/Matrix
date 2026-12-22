from flask import Blueprint, render_template, session, redirect, url_for, request, flash
import psycopg2
from psycopg2.extras import RealDictCursor

from services.vendas_ramos_service import ramos_da_empresa

configuracoes_bp = Blueprint("configuracoes", __name__, url_prefix="/configuracoes")


def get_connection():
    return psycopg2.connect(
        dbname="postgres",
        user="postgres.uaafkuovkzkozmscyapw",
        password="DataMatrix@1962#",
        host="aws-1-us-east-1.pooler.supabase.com",
        port=6543,
        sslmode="require"
    )


@configuracoes_bp.route("/menu")
def menu_configuracoes():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    return render_template(
        "menu_configuracoes.html",
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("sistema.selecionar_sistema"),
        texto_voltar="← Voltar"
    )


@configuracoes_bp.route("/filiais")
def config_filiais():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT
                f.cod_filial,
                f.nome_filial,
                f.nome_filial_importacao,
                f.cnpj,
                f.ativo,
                f.industria,
                COUNT(l.id_lancamento) AS qt_lancamentos
            FROM filiais f
            LEFT JOIN lancamentos l
                ON l.cod_empresa = f.cod_empresa
               AND l.cod_filial = f.cod_filial
            WHERE f.cod_empresa = %s
            GROUP BY
                f.cod_filial,
                f.nome_filial,
                f.nome_filial_importacao,
                f.cnpj,
                f.ativo,
                f.industria
            ORDER BY f.cod_filial
        """, (cod_empresa,))
        filiais = cur.fetchall()
    finally:
        cur.close()
        conn.close()

    return render_template(
        "config_filiais.html",
        nome_empresa=session.get("nome_empresa", ""),
        cod_empresa=cod_empresa,
        filiais=filiais,
        mostrar_industria=ramos_da_empresa(cod_empresa)["moda"],
        url_voltar=url_for("configuracoes.menu_configuracoes"),
        texto_voltar="← Voltar"
    )


@configuracoes_bp.route("/filiais/novo", methods=["POST"])
def config_filiais_novo():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT COALESCE(MAX(cod_filial), 0) + 1 AS proximo
            FROM filiais
            WHERE cod_empresa = %s
        """, (cod_empresa,))
        proximo = cur.fetchone()["proximo"]

        cur.execute("""
            INSERT INTO filiais (
                cod_empresa,
                cod_filial,
                nome_filial,
                nome_filial_importacao,
                ativo
            )
            VALUES (%s, %s, %s, %s, %s)
        """, (
            cod_empresa,
            proximo,
            "",
            None,
            True
        ))

        conn.commit()
        flash("Nova filial criada com sucesso.", "success")
    except Exception as e:
        conn.rollback()
        flash(f"Erro ao criar filial: {e}", "error")
    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.menu_configuracoes"))


@configuracoes_bp.route("/filiais/salvar", methods=["POST"])
def config_filiais_salvar():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    cod_filial_original = (request.form.get("cod_filial_original") or "").strip()
    cod_filial = (request.form.get("cod_filial") or "").strip()
    nome_filial = (request.form.get("nome_filial") or "").strip()
    nome_filial_importacao = (request.form.get("nome_filial_importacao") or "").strip()
    cnpj = (request.form.get("cnpj") or "").strip()
    ativo = request.form.get("ativo") == "on"
    # Só a empresa de moda tem a coluna na tela; sem ela, fica como está.
    industria = (request.form.get("industria") == "on"
                 if "tem_industria" in request.form else None)

    if cnpj:
        digitos = "".join(ch for ch in cnpj if ch.isdigit())
        if len(digitos) != 14:
            flash("CNPJ inválido: precisa ter 14 dígitos.", "error")
            return redirect(url_for("configuracoes.config_filiais"))
        cnpj = f"{digitos[:2]}.{digitos[2:5]}.{digitos[5:8]}/{digitos[8:12]}-{digitos[12:]}"

    if not cod_filial:
        flash("O código da filial é obrigatório.", "error")
        return redirect(url_for("configuracoes.config_filiais"))

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            UPDATE filiais
            SET
                cod_filial = %s,
                nome_filial = %s,
                nome_filial_importacao = %s,
                cnpj = %s,
                ativo = %s,
                industria = COALESCE(%s, industria)
            WHERE cod_empresa = %s
              AND cod_filial = %s
        """, (
            cod_filial,
            nome_filial,
            nome_filial_importacao if nome_filial_importacao else None,
            cnpj or None,
            ativo,
            industria,
            cod_empresa,
            cod_filial_original
        ))

        conn.commit()
        flash("Filial salva com sucesso.", "success")
    except Exception as e:
        conn.rollback()
        flash(f"Erro ao salvar filial: {e}", "error")
    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_filiais"))


@configuracoes_bp.route("/filiais/excluir", methods=["POST"])
def config_filiais_excluir():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    cod_filial = (request.form.get("cod_filial") or "").strip()

    if not cod_filial:
        flash("Filial inválida.", "error")
        return redirect(url_for("configuracoes.config_filiais"))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT COUNT(*) AS qt
            FROM lancamentos
            WHERE cod_empresa = %s
              AND cod_filial = %s
        """, (cod_empresa, cod_filial))
        qt = cur.fetchone()["qt"]

        if qt > 0:
            flash(f"Não é possível excluir. Esta filial possui {qt} lançamento(s).", "error")
            return redirect(url_for("configuracoes.config_filiais"))

        cur.execute("""
            DELETE FROM filiais
            WHERE cod_empresa = %s
              AND cod_filial = %s
        """, (cod_empresa, cod_filial))

        conn.commit()
        flash("Filial excluída com sucesso.", "success")
    except Exception as e:
        conn.rollback()
        flash(f"Erro ao excluir filial: {e}", "error")
    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_filiais"))


@configuracoes_bp.route("/usuarios")
def config_usuarios():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    return "Tela de Cadastro de Usuários"

# =========================================
# AREAS
# =========================================

@configuracoes_bp.route("/areas")
def config_areas():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:

        cur.execute("""
            SELECT
                id_area,
                nome_area,
                ativo
            FROM areas
            WHERE cod_empresa = %s
            ORDER BY nome_area
        """, (cod_empresa,))

        areas = cur.fetchall() or []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "config_areas.html",
        nome_empresa=session.get("nome_empresa", ""),
        cod_empresa=cod_empresa,
        areas=areas,
        url_voltar=url_for("configuracoes.menu_configuracoes"),
        texto_voltar="← Voltar"
    )


@configuracoes_bp.route("/areas/novo", methods=["POST"])
def config_areas_novo():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor()

    try:

        cur.execute("""
            INSERT INTO areas (
                cod_empresa,
                nome_area,
                ativo
            )
            VALUES (%s, %s, TRUE)
        """, (
            cod_empresa,
            "Nova Área",
        ))

        conn.commit()

        flash("Área criada com sucesso.", "success")

    except Exception as e:

        conn.rollback()
        flash(f"Erro ao criar área: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_areas"))


@configuracoes_bp.route("/areas/salvar", methods=["POST"])
def config_areas_salvar():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    id_area = (request.form.get("id_area") or "").strip()
    nome_area = (request.form.get("nome_area") or "").strip()
    ativo = request.form.get("ativo") == "on"

    if not id_area:
        flash("Área inválida.", "error")
        return redirect(url_for("configuracoes.config_areas"))

    conn = get_connection()
    cur = conn.cursor()

    try:

        cur.execute("""
            UPDATE areas
            SET
                nome_area = %s,
                ativo = %s,
                atualizado_em = NOW()
            WHERE cod_empresa = %s
              AND id_area = %s
        """, (
            nome_area,
            ativo,
            cod_empresa,
            id_area
        ))

        conn.commit()

        flash("Área salva com sucesso.", "success")

    except Exception as e:

        conn.rollback()
        flash(f"Erro ao salvar área: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_areas"))


@configuracoes_bp.route("/areas/excluir", methods=["POST"])
def config_areas_excluir():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    id_area = (request.form.get("id_area") or "").strip()

    conn = get_connection()
    cur = conn.cursor()

    try:

        cur.execute("""
            DELETE FROM areas
            WHERE cod_empresa = %s
              AND id_area = %s
        """, (
            cod_empresa,
            id_area
        ))

        conn.commit()

        flash("Área excluída com sucesso.", "success")

    except Exception as e:

        conn.rollback()
        flash(f"Erro ao excluir área: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_areas"))


# =========================================
# CONFIGURACAO AREAS x FILIAIS
# =========================================

@configuracoes_bp.route("/areas-filiais")
def config_areas_filiais():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:

        cur.execute("""
            SELECT
                id_area,
                nome_area
            FROM areas
            WHERE cod_empresa = %s
              AND ativo = TRUE
            ORDER BY nome_area
        """, (cod_empresa,))

        areas = cur.fetchall() or []

        cur.execute("""
            SELECT
                cod_filial,
                nome_filial
            FROM filiais
            WHERE cod_empresa = %s
            ORDER BY cod_filial
        """, (cod_empresa,))

        filiais = cur.fetchall() or []

        cur.execute("""
            SELECT
                af.id_area_filial,
                af.id_area,
                af.cod_filial,
                af.ordem,
                a.nome_area,
                f.nome_filial
            FROM areas_filiais af

            LEFT JOIN areas a
              ON a.id_area = af.id_area

            LEFT JOIN filiais f
              ON f.cod_empresa = af.cod_empresa
             AND f.cod_filial = af.cod_filial

            WHERE af.cod_empresa = %s

            ORDER BY
                a.nome_area,
                af.ordem,
                af.cod_filial
        """, (cod_empresa,))

        vinculacoes = cur.fetchall() or []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "config_areas_filiais.html",
        nome_empresa=session.get("nome_empresa", ""),
        cod_empresa=cod_empresa,
        areas=areas,
        filiais=filiais,
        vinculacoes=vinculacoes,
        url_voltar=url_for("configuracoes.menu_configuracoes"),
        texto_voltar="← Voltar"
    )


@configuracoes_bp.route("/areas-filiais/salvar", methods=["POST"])
def config_areas_filiais_salvar():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    id_area = (request.form.get("id_area") or "").strip()
    cod_filial = (request.form.get("cod_filial") or "").strip()
    ordem = (request.form.get("ordem") or "10").strip()

    conn = get_connection()
    cur = conn.cursor()

    try:

        cur.execute("""
            INSERT INTO areas_filiais (
                cod_empresa,
                id_area,
                cod_filial,
                ordem
            )
            VALUES (%s, %s, %s, %s)

            ON CONFLICT (cod_empresa, cod_filial)
            DO UPDATE SET
                id_area = EXCLUDED.id_area,
                ordem = EXCLUDED.ordem,
                atualizado_em = NOW()
        """, (
            cod_empresa,
            id_area,
            cod_filial,
            ordem
        ))

        conn.commit()

        flash("Configuração salva com sucesso.", "success")

    except Exception as e:

        conn.rollback()
        flash(f"Erro ao salvar configuração: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_areas_filiais"))

@configuracoes_bp.route("/areas-filiais/alterar", methods=["POST"])
def config_areas_filiais_alterar():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    id_area_filial = (request.form.get("id_area_filial") or "").strip()
    ordem = (request.form.get("ordem") or "10").strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            UPDATE areas_filiais
            SET
                ordem = %s,
                atualizado_em = NOW()
            WHERE cod_empresa = %s
              AND id_area_filial = %s
        """, (
            ordem,
            cod_empresa,
            id_area_filial
        ))

        conn.commit()
        flash("Ordem alterada com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao alterar ordem: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_areas_filiais"))


@configuracoes_bp.route("/areas-filiais/excluir", methods=["POST"])
def config_areas_filiais_excluir():

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    id_area_filial = (request.form.get("id_area_filial") or "").strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM areas_filiais
            WHERE cod_empresa = %s
              AND id_area_filial = %s
        """, (
            cod_empresa,
            id_area_filial
        ))

        conn.commit()
        flash("Configuração excluída com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao excluir configuração: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("configuracoes.config_areas_filiais"))

# =========================================
# CONFIGURAÇÃO DE PDV
# =========================================
# Trava de proteção do módulo: empresa não marcada aqui não enxerga o PDV em
# lugar nenhum — nem no menu, nem pela URL, nem para o superusuário.

@configuracoes_bp.route("/pdv", methods=["GET", "POST"])
def config_pdv():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    from security_helpers import usuario_tem_permissao
    from services.pdv_service import empresa_opera_pdv, definir_opera_pdv

    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()
    if tipo_global != "superusuario":
        if not usuario_tem_permissao(session["id_usuario"], cod_empresa,
                                     "CONFIGURACOES", "CONFIGURACAO_PDV"):
            flash("Você não tem permissão para configurar o PDV.", "error")
            return redirect(url_for("configuracoes.menu_configuracoes"))

    if request.method == "POST":
        definir_opera_pdv(cod_empresa, request.form.get("opera_pdv") == "on")
        flash("Configuração de PDV salva.", "sucesso")
        return redirect(url_for("configuracoes.config_pdv"))

    return render_template(
        "config_pdv.html",
        nome_empresa=session.get("nome_empresa", ""),
        empresa_ativa=cod_empresa,
        opera_pdv=empresa_opera_pdv(cod_empresa),
        url_voltar=url_for("configuracoes.menu_configuracoes"),
        texto_voltar="← Voltar",
    )


# =========================
# AGRUPAMENTO DE FILIAIS
# =========================
# Uma filial aparece dentro de outra nas telas de vendas (EMP012: LO GNV dentro
# do LO). Regras de leitura em services/agrupamento_filiais_service.py.
@configuracoes_bp.route("/agrupamento-filiais", methods=["GET", "POST"])
def config_agrupamento_filiais():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    from security_helpers import usuario_tem_permissao
    from db import get_connection as conexao_matrx

    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()
    if tipo_global != "superusuario":
        if not usuario_tem_permissao(session["id_usuario"], cod_empresa,
                                     "CONFIGURACOES", "AGRUPAMENTO_FILIAIS"):
            flash("Você não tem permissão para agrupar filiais.", "error")
            return redirect(url_for("configuracoes.menu_configuracoes"))

    conn = conexao_matrx()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cod_filial, nome_filial
            FROM filiais
            WHERE cod_empresa = %s
            ORDER BY cod_filial
        """, (cod_empresa,))
        filiais = cur.fetchall()
        codigos = {int(f["cod_filial"]) for f in filiais}

        if request.method == "POST":
            # Uma escolha por filial: "" = aparece sozinha; número = dentro dela.
            novo = {}
            for f in filiais:
                cod = int(f["cod_filial"])
                txt = (request.form.get(f"destino_{cod}") or "").strip()
                if not txt:
                    continue
                try:
                    destino = int(txt)
                except ValueError:
                    destino = None
                if destino not in codigos or destino == cod:
                    flash(f"Filial {cod}: destino inválido.", "error")
                    return redirect(url_for("configuracoes.config_agrupamento_filiais"))
                novo[cod] = destino

            # Destino não pode ser, ele mesmo, absorvido por outra (sem cadeia).
            for cod, destino in novo.items():
                if destino in novo:
                    flash(f"A filial {destino} recebe a {cod}, então não pode ficar "
                          f"dentro de outra.", "error")
                    return redirect(url_for("configuracoes.config_agrupamento_filiais"))

            cur.execute("DELETE FROM filiais_agrupamentos WHERE cod_empresa = %s",
                        (cod_empresa,))
            for cod, destino in sorted(novo.items()):
                cur.execute("""
                    INSERT INTO filiais_agrupamentos
                        (cod_empresa, cod_filial, cod_filial_destino, id_usuario, nome_usuario)
                    VALUES (%s, %s, %s, %s, %s)
                """, (cod_empresa, cod, destino, session.get("id_usuario"),
                      session.get("nome_usuario")))
            conn.commit()
            flash("Agrupamento de filiais salvo.", "sucesso")
            return redirect(url_for("configuracoes.config_agrupamento_filiais"))

        cur.execute("""
            SELECT cod_filial, cod_filial_destino
            FROM filiais_agrupamentos
            WHERE cod_empresa = %s
        """, (cod_empresa,))
        atual = {int(r["cod_filial"]): int(r["cod_filial_destino"]) for r in cur.fetchall()}
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    return render_template(
        "config_agrupamento_filiais.html",
        nome_empresa=session.get("nome_empresa", ""),
        empresa_ativa=cod_empresa,
        filiais=filiais,
        atual=atual,
        url_voltar=url_for("configuracoes.menu_configuracoes"),
        texto_voltar="← Voltar",
    )
