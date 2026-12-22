"""Módulo Suprimentos."""
import re
import unicodedata
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from flask import Blueprint, flash, jsonify, redirect, render_template, request, session, url_for
from psycopg2.extras import RealDictCursor

from db import get_connection
from security_helpers import permissao_obrigatoria, usuario_tem_permissao

suprimentos_bp = Blueprint("suprimentos", __name__, url_prefix="/suprimentos")


def _pode(opcao):
    if session.get("tipo_global") == "superusuario":
        return True
    return usuario_tem_permissao(
        session["id_usuario"], str(session["cod_empresa"]).strip(), "SUPRIMENTOS", opcao)


# ------------------------------------------------------------------
# MENU
# ------------------------------------------------------------------

@suprimentos_bp.route("/")
@permissao_obrigatoria("SUPRIMENTOS", "MENU")
def menu_suprimentos():
    return render_template(
        "suprimentos/menu.html",
        nome_empresa=session.get("nome_empresa", ""),
        pode={"USO_CONSUMO": _pode("USO_CONSUMO")},
        url_voltar=url_for("sistema.selecionar_sistema"),
    )


# ------------------------------------------------------------------
# USO E CONSUMO
# ------------------------------------------------------------------

@suprimentos_bp.route("/uso-consumo")
@permissao_obrigatoria("SUPRIMENTOS", "USO_CONSUMO", redirecionar_para="suprimentos.menu_suprimentos")
def menu_uso_consumo():
    return render_template(
        "suprimentos/menu_uso_consumo.html",
        nome_empresa=session.get("nome_empresa", ""),
        pode={"ORCAMENTO": _pode("ORCAMENTO_USO_CONSUMO"),
              "COMPRAS": _pode("COMPRAS_USO_CONSUMO"),
              "RELATORIO_ANUAL": _pode("RELATORIO_ANUAL_USO_CONSUMO")},
        url_voltar=url_for("suprimentos.menu_suprimentos"),
    )


NOMES_MESES = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho",
               "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]


def _valor_br(texto):
    """'1.000', '1.000,50', '700' → Decimal. Vazio → None. Inválido → ValueError."""
    texto = re.sub(r"\s|R\$", "", texto or "")
    if not texto:
        return None
    if "," in texto:
        texto = texto.replace(".", "").replace(",", ".")
    elif re.fullmatch(r"\d{1,3}(\.\d{3})+", texto):
        texto = texto.replace(".", "")
    if not re.fullmatch(r"\d{1,10}(\.\d*)?", texto):
        raise ValueError(texto)
    try:
        return Decimal(texto).quantize(Decimal("0.01"))
    except InvalidOperation:
        raise ValueError(texto)


def _valor_tela(valor):
    if valor is None:
        return ""
    return f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _ler_periodo(origem):
    """(ano, mes) do pedido, ou None se faltar ou não for um mês válido."""
    ano, mes = origem.get("ano", type=int), origem.get("mes", type=int)
    if ano and mes and 2000 <= ano <= 2100 and 1 <= mes <= 12:
        return ano, mes
    return None


@suprimentos_bp.route("/uso-consumo/orcamento", methods=["GET", "POST"])
@permissao_obrigatoria("SUPRIMENTOS", "ORCAMENTO_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def orcamento_uso_consumo():
    """Limite de gasto e delimitadores de cada posto, mês a mês."""
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = datetime.now(ZoneInfo("America/Recife")).date()

    if request.method == "POST":
        periodo = _ler_periodo(request.form)
        if not periodo:
            # sem mês não se adivinha: gravaria (ou apagaria) o mês errado
            flash("Mês ou ano não informado. Nada foi gravado.", "error")
            return redirect(url_for("suprimentos.orcamento_uso_consumo"))
    else:
        periodo = _ler_periodo(request.args) or (hoje.year, hoje.month)
    ano, mes = periodo
    anterior = (ano, mes - 1) if mes > 1 else (ano - 1, 12)
    seguinte = (ano, mes + 1) if mes < 12 else (ano + 1, 1)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT f.cod_filial::int AS cod_filial, f.nome_filial,
                   o.id_suprimentos_orcamento AS id_orcamento, o.limite_gasto, o.delimitadores,
                   a.limite_gasto AS limite_anterior, a.delimitadores AS delimitadores_anterior
            FROM filiais f
            LEFT JOIN suprimentos_orcamentos o
                   ON o.cod_empresa = f.cod_empresa AND o.cod_filial = f.cod_filial::int
                  AND o.ano = %s AND o.mes = %s
            LEFT JOIN suprimentos_orcamentos a
                   ON a.cod_empresa = f.cod_empresa AND a.cod_filial = f.cod_filial::int
                  AND a.ano = %s AND a.mes = %s
            WHERE f.cod_empresa = %s
              AND (COALESCE(f.ativo, TRUE) OR o.id_suprimentos_orcamento IS NOT NULL)
            ORDER BY f.cod_filial::int
        """, (ano, mes, *anterior, cod_empresa))
        linhas = cur.fetchall()
        for l in linhas:
            l["valor"] = _valor_tela(l["limite_gasto"])
            l["texto"] = l["delimitadores"] or ""
            l["valor_anterior"] = _valor_tela(l["limite_anterior"])
            l["erro"] = False

        if request.method == "POST":
            gravar, apagar, erros = [], [], []
            for l in linhas:
                campo = f"limite_{l['cod_filial']}"
                # posto que não veio no formulário fica como está
                if campo not in request.form or f"delim_{l['cod_filial']}" not in request.form:
                    continue
                l["valor"] = request.form[campo].strip()
                l["texto"] = " ".join(request.form[f"delim_{l['cod_filial']}"].split())
                try:
                    limite = _valor_br(l["valor"])
                except ValueError:
                    l["erro"] = True
                    erros.append(l["nome_filial"])
                    continue
                if limite is None and not l["texto"]:
                    apagar.append(l["cod_filial"])
                else:
                    gravar.append((cod_empresa, l["cod_filial"], ano, mes, limite, l["texto"] or None))
            if erros:
                flash("Limite de gasto inválido em: " + ", ".join(erros) + ". Nada foi gravado.", "error")
            elif not gravar and not apagar:
                flash("Nenhum posto recebido. Nada foi gravado.", "error")
            else:
                for g in gravar:
                    cur.execute("""
                        INSERT INTO suprimentos_orcamentos
                            (cod_empresa, cod_filial, ano, mes, limite_gasto, delimitadores)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (cod_empresa, cod_filial, ano, mes) DO UPDATE
                           SET limite_gasto = EXCLUDED.limite_gasto,
                               delimitadores = EXCLUDED.delimitadores,
                               atualizado_em = now()
                         WHERE (suprimentos_orcamentos.limite_gasto, suprimentos_orcamentos.delimitadores)
                               IS DISTINCT FROM (EXCLUDED.limite_gasto, EXCLUDED.delimitadores)
                    """, g)
                if apagar:
                    cur.execute("""
                        DELETE FROM suprimentos_orcamentos
                        WHERE cod_empresa = %s AND ano = %s AND mes = %s AND cod_filial = ANY(%s)
                    """, (cod_empresa, ano, mes, apagar))
                conn.commit()
                flash(f"Orçamento de {NOMES_MESES[mes - 1]}/{ano} gravado.", "success")
                return redirect(url_for("suprimentos.orcamento_uso_consumo", ano=ano, mes=mes))
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    return render_template(
        "suprimentos/orcamento_uso_consumo.html",
        nome_empresa=session.get("nome_empresa", ""),
        linhas=linhas, ano=ano, mes=mes, nomes_meses=NOMES_MESES,
        anos=sorted(set(range(2026, hoje.year + 2)) | {ano}),
        ja_informado=any(l["id_orcamento"] for l in linhas),
        tem_anterior=any(l["limite_anterior"] is not None or l["delimitadores_anterior"] for l in linhas),
        nav_anterior=anterior, nav_seguinte=seguinte,
        rotulo_anterior=f"{NOMES_MESES[anterior[1] - 1]}/{anterior[0]}",
        url_voltar=url_for("suprimentos.menu_uso_consumo"),
    )


# ------------------------------------------------------------------
# USO E CONSUMO — LANÇAMENTO DE COMPRAS
# ------------------------------------------------------------------

def _hoje_br():
    return datetime.now(ZoneInfo("America/Recife")).date()


def _data_iso(texto):
    try:
        return date.fromisoformat((texto or "").strip())
    except ValueError:
        return None


def _chave_fornecedor(nome):
    """'Mercadinho  São José' → 'MERCADINHO SAO JOSE' (identidade do fornecedor)."""
    sem_acento = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode()
    return " ".join(sem_acento.upper().split())


def _id_fornecedor(cur, cod_empresa, nome, id_compra=None):
    """Acha o fornecedor pelo nome ou o cadastra. Sem nome → None.
    Fornecedor excluído volta às sugestões quando é usado de novo — mas não
    quando só se edita uma compra que já era dele."""
    if not nome:
        return None
    cur.execute("""
        INSERT INTO suprimentos_fornecedores (cod_empresa, nome, chave)
        VALUES (%s, %s, %s)
        ON CONFLICT (cod_empresa, chave) DO UPDATE
           SET ativo = suprimentos_fornecedores.ativo OR NOT EXISTS (
                   SELECT 1 FROM suprimentos_compras c
                   WHERE c.id_suprimentos_compra = %s
                     AND c.id_suprimentos_fornecedor = suprimentos_fornecedores.id_suprimentos_fornecedor)
        RETURNING id_suprimentos_fornecedor
    """, (cod_empresa, nome, _chave_fornecedor(nome), id_compra))
    return cur.fetchone()[0]


def _inicio_e_fim(ano, mes):
    return date(ano, mes, 1), (date(ano, mes + 1, 1) if mes < 12 else date(ano + 1, 1, 1))


@suprimentos_bp.route("/uso-consumo/compras")
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def compras_uso_consumo():
    """Compras do mês. O saldo de cada linha é o limite do posto no mês menos o
    que ele comprou até ali, na ordem da data (e, no mesmo dia, do lançamento)."""
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = _hoje_br()
    ano, mes = _ler_periodo(request.args) or (hoje.year, hoje.month)
    inicio, fim = _inicio_e_fim(ano, mes)
    filial = request.args.get("filial", type=int)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT f.cod_filial::int AS cod_filial, f.nome_filial, COALESCE(f.ativo, TRUE) AS ativo,
                   o.limite_gasto, o.delimitadores,
                   COALESCE(c.gasto, 0) AS gasto, COALESCE(c.qtd, 0) AS qtd
            FROM filiais f
            LEFT JOIN suprimentos_orcamentos o
                   ON o.cod_empresa = f.cod_empresa AND o.cod_filial = f.cod_filial::int
                  AND o.ano = %s AND o.mes = %s
            LEFT JOIN (SELECT cod_filial, SUM(valor) AS gasto, COUNT(*) AS qtd
                       FROM suprimentos_compras
                       WHERE cod_empresa = %s AND data >= %s AND data < %s
                       GROUP BY cod_filial) c ON c.cod_filial = f.cod_filial::int
            WHERE f.cod_empresa = %s
            ORDER BY f.cod_filial::int
        """, (ano, mes, cod_empresa, inicio, fim, cod_empresa))
        postos = cur.fetchall()
        cur.execute("""
            SELECT c.id_suprimentos_compra AS id_compra, c.cod_filial, c.data, c.valor,
                   c.observacao, c.nome_usuario, f.nome AS fornecedor,
                   SUM(c.valor) OVER (PARTITION BY c.cod_filial
                                      ORDER BY c.data, c.id_suprimentos_compra) AS acumulado
            FROM suprimentos_compras c
            LEFT JOIN suprimentos_fornecedores f USING (id_suprimentos_fornecedor)
            WHERE c.cod_empresa = %s AND c.data >= %s AND c.data < %s
            ORDER BY c.data, c.id_suprimentos_compra
        """, (cod_empresa, inicio, fim))
        compras = cur.fetchall()
        # só os que têm compra: nome digitado errado e corrigido deixa de ser sugerido
        cur.execute("""
            SELECT f.nome FROM suprimentos_fornecedores f
            WHERE f.cod_empresa = %s AND f.ativo
              AND EXISTS (SELECT 1 FROM suprimentos_compras c
                          WHERE c.id_suprimentos_fornecedor = f.id_suprimentos_fornecedor)
            ORDER BY f.chave
        """, (cod_empresa,))
        fornecedores = [f["nome"] for f in cur.fetchall()]
    finally:
        cur.close()
        conn.close()

    por_cod = {p["cod_filial"]: p for p in postos}
    if filial not in por_cod:
        filial = None
    compras = [c for c in compras if filial is None or c["cod_filial"] == filial]
    for c in compras:
        posto = por_cod.get(c["cod_filial"], {})
        limite = posto.get("limite_gasto")
        c["nome_filial"] = posto.get("nome_filial", c["cod_filial"])
        c["limite"] = limite
        c["saldo"] = None if limite is None else limite - c["acumulado"]
    resumo = [p for p in postos if p["qtd"] or p["limite_gasto"] is not None]
    for p in resumo:
        limite = p["limite_gasto"]
        p["saldo"] = None if limite is None else limite - p["gasto"]
        p["pct"] = p["gasto"] / limite * 100 if limite else None

    # data sugerida: a do último lançamento gravado, ou hoje (ou o fim do mês em tela)
    data_sugerida = _data_iso(request.args.get("data"))
    if not data_sugerida or not inicio <= data_sugerida < fim:
        data_sugerida = hoje if inicio <= hoje < fim else (
            date.fromordinal(fim.toordinal() - 1) if fim <= hoje else hoje)

    return render_template(
        "suprimentos/compras_uso_consumo.html",
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano, mes=mes, nomes_meses=NOMES_MESES,
        anos=sorted(set(range(2026, hoje.year + 2)) | {ano}),
        nav_anterior=(ano, mes - 1) if mes > 1 else (ano - 1, 12),
        nav_seguinte=(ano, mes + 1) if mes < 12 else (ano + 1, 1),
        postos=[p for p in postos if p["ativo"] or p["qtd"]],
        filial=filial, compras=compras, resumo=resumo, fornecedores=fornecedores,
        total_compras=sum(c["valor"] for c in compras),
        total_limite=sum(p["limite_gasto"] or 0 for p in resumo),
        total_gasto=sum(p["gasto"] for p in resumo),
        data_sugerida=data_sugerida, hoje=hoje, br=_valor_tela,
        url_voltar=url_for("suprimentos.menu_uso_consumo"),
    )


@suprimentos_bp.route("/uso-consumo/compras/saldo")
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def saldo_compra_uso_consumo():
    """Saldo do posto antes da compra que está sendo digitada: limite do mês da
    data menos o que já foi comprado até ela. `id` = compra em edição, que fica
    fora da conta e mantém o seu lugar entre as do mesmo dia."""
    cod_empresa = str(session["cod_empresa"]).strip()
    data = _data_iso(request.args.get("data"))
    filial = request.args.get("filial", type=int)
    id_compra = request.args.get("id", type=int)
    if not data or not filial:
        return jsonify(ok=False), 400
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT limite_gasto, delimitadores FROM suprimentos_orcamentos
            WHERE cod_empresa = %s AND cod_filial = %s AND ano = %s AND mes = %s
        """, (cod_empresa, filial, data.year, data.month))
        orcamento = cur.fetchone() or {}
        cur.execute("""
            SELECT COALESCE(SUM(valor), 0) AS gasto
            FROM suprimentos_compras
            WHERE cod_empresa = %s AND cod_filial = %s AND data >= %s
              AND (data < %s OR (data = %s AND (%s::int IS NULL OR id_suprimentos_compra < %s)))
        """, (cod_empresa, filial, data.replace(day=1), data, data, id_compra, id_compra))
        gasto = cur.fetchone()["gasto"]
    finally:
        cur.close()
        conn.close()
    limite = orcamento.get("limite_gasto")
    return jsonify(ok=True, limite=None if limite is None else float(limite),
                   gasto=float(gasto), delimitadores=orcamento.get("delimitadores") or "")


@suprimentos_bp.route("/uso-consumo/compras/salvar", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def salvar_compra_uso_consumo():
    """Inclui ou edita uma compra. Responde JSON: na recusa a tela não perde o digitado."""
    cod_empresa = str(session["cod_empresa"]).strip()

    def falhar(mensagem, campo=None, status=400):
        return jsonify(ok=False, erro=mensagem, campo=campo), status

    texto_id = request.form.get("id_compra", "").strip()
    if texto_id and not texto_id.isdigit():
        return falhar("Lançamento inválido.")
    data = _data_iso(request.form.get("data"))
    if not data or data.year < 2000:
        return falhar("Informe a data da compra.", "data")
    if data > _hoje_br():
        return falhar("A data da compra não pode ser futura.", "data")
    filial = request.form.get("cod_filial", type=int)
    if not filial:
        return falhar("Escolha o posto.", "cod_filial")
    try:
        valor = _valor_br(request.form.get("valor"))
    except ValueError:
        return falhar("Valor inválido.", "valor")
    if not valor:
        return falhar("Informe o valor da compra.", "valor")
    observacao = " ".join(request.form.get("observacao", "").split()) or None
    fornecedor = " ".join(request.form.get("fornecedor", "").split())
    if len(fornecedor) > 80 or (fornecedor and not _chave_fornecedor(fornecedor)):
        return falhar("Nome do fornecedor inválido.", "fornecedor")

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT 1 FROM filiais WHERE cod_empresa = %s AND cod_filial::int = %s",
                    (cod_empresa, filial))
        if not cur.fetchone():
            return falhar("Posto não encontrado.", "cod_filial")
        id_fornecedor = _id_fornecedor(cur, cod_empresa, fornecedor, int(texto_id) if texto_id else None)
        if texto_id:
            cur.execute("""
                UPDATE suprimentos_compras
                   SET data = %s, cod_filial = %s, valor = %s, observacao = %s,
                       id_suprimentos_fornecedor = %s, atualizado_em = now()
                 WHERE id_suprimentos_compra = %s AND cod_empresa = %s
            """, (data, filial, valor, observacao, id_fornecedor, int(texto_id), cod_empresa))
            if not cur.rowcount:
                conn.rollback()
                return falhar("Esse lançamento não existe mais. Recarregue a tela.", status=404)
        else:
            cur.execute("""
                INSERT INTO suprimentos_compras
                    (cod_empresa, cod_filial, data, valor, observacao, id_suprimentos_fornecedor,
                     id_usuario, nome_usuario)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """, (cod_empresa, filial, data, valor, observacao, id_fornecedor,
                  session["id_usuario"], session.get("nome_usuario")))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    flash("Compra alterada." if texto_id else "Compra lançada.", "success")
    filtro = request.form.get("filtro_filial", type=int)
    return jsonify(ok=True, url=url_for(
        "suprimentos.compras_uso_consumo", ano=data.year, mes=data.month, data=data.isoformat(),
        # gravou em outro posto: tira o filtro, senão a compra não apareceria
        filial=filtro if filtro == filial else None))


@suprimentos_bp.route("/uso-consumo/compras/<int:id_compra>/data", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def mudar_data_compra_uso_consumo(id_compra):
    """Setinhas ↑ ↓ do grid: muda só a data da compra."""
    data = _data_iso(request.form.get("data"))
    if not data or data.year < 2000:
        return jsonify(ok=False, erro="Data inválida."), 400
    if data > _hoje_br():
        return jsonify(ok=False, erro="A data da compra não pode ser futura."), 400
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            UPDATE suprimentos_compras SET data = %s, atualizado_em = now()
            WHERE id_suprimentos_compra = %s AND cod_empresa = %s
        """, (data, id_compra, str(session["cod_empresa"]).strip()))
        alterados = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    if not alterados:
        return jsonify(ok=False, erro="Esse lançamento não existe mais. Recarregue a tela."), 404
    return jsonify(ok=True)


@suprimentos_bp.route("/uso-consumo/compras/<int:id_compra>/excluir", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def excluir_compra_uso_consumo(id_compra):
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            DELETE FROM suprimentos_compras
            WHERE id_suprimentos_compra = %s AND cod_empresa = %s
        """, (id_compra, str(session["cod_empresa"]).strip()))
        removidos = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    if removidos:
        flash("Compra excluída.", "success")
    else:
        flash("Esse lançamento não existe mais.", "error")
    ano, mes = _ler_periodo(request.form) or (None, None)
    return redirect(url_for("suprimentos.compras_uso_consumo", ano=ano, mes=mes,
                            filial=request.form.get("filial", type=int)))


@suprimentos_bp.route("/uso-consumo/fornecedores", methods=["GET", "POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def fornecedores_uso_consumo():
    """Fornecedores sugeridos no lançamento. Excluir = parar de sugerir."""
    cod_empresa = str(session["cod_empresa"]).strip()
    # de onde veio, para o Voltar cair no mesmo mês e posto
    ano, mes = _ler_periodo(request.args) or (None, None)
    volta = {"ano": ano, "mes": mes, "filial": request.args.get("filial", type=int)}
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        if request.method == "POST":
            cur.execute("""
                UPDATE suprimentos_fornecedores SET ativo = FALSE
                WHERE id_suprimentos_fornecedor = %s AND cod_empresa = %s AND ativo
                RETURNING nome
            """, (request.form.get("id_fornecedor", type=int), cod_empresa))
            excluido = cur.fetchone()
            conn.commit()
            if excluido:
                flash(f"{excluido['nome']} não será mais sugerido.", "success")
            else:
                flash("Esse fornecedor já não estava na lista.", "error")
            return redirect(url_for("suprimentos.fornecedores_uso_consumo", **volta))
        cur.execute("""
            SELECT f.id_suprimentos_fornecedor AS id_fornecedor, f.nome,
                   COUNT(*) AS compras, MAX(c.data) AS ultima
            FROM suprimentos_fornecedores f
            JOIN suprimentos_compras c USING (id_suprimentos_fornecedor)
            WHERE f.cod_empresa = %s AND f.ativo
            GROUP BY f.id_suprimentos_fornecedor
            ORDER BY f.chave
        """, (cod_empresa,))
        fornecedores = cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    return render_template(
        "suprimentos/fornecedores_uso_consumo.html",
        nome_empresa=session.get("nome_empresa", ""),
        fornecedores=fornecedores,
        url_voltar=url_for("suprimentos.compras_uso_consumo", **volta),
    )


# ------------------------------------------------------------------
# USO E CONSUMO — RELATÓRIO ANUAL
# ------------------------------------------------------------------

@suprimentos_bp.route("/uso-consumo/relatorio-anual")
@permissao_obrigatoria("SUPRIMENTOS", "RELATORIO_ANUAL_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def relatorio_anual_uso_consumo():
    """Gasto de cada posto, mês a mês, contra o limite do orçamento."""
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = _hoje_br()
    ano = request.args.get("ano", type=int)
    if not ano or not 2000 <= ano <= 2100:
        ano = hoje.year
    # o limite do ano só soma os meses que já começaram: o de um mês futuro
    # esconderia o estouro do que já foi gasto
    ultimo_mes = 12 if ano < hoje.year else hoje.month if ano == hoje.year else 0

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cod_filial::int AS cod_filial, nome_filial, COALESCE(ativo, TRUE) AS ativo
            FROM filiais WHERE cod_empresa = %s ORDER BY cod_filial::int
        """, (cod_empresa,))
        filiais = cur.fetchall()
        cur.execute("""
            SELECT cod_filial, EXTRACT(MONTH FROM data)::int AS mes, SUM(valor) AS gasto
            FROM suprimentos_compras
            WHERE cod_empresa = %s AND data >= %s AND data < %s
            GROUP BY 1, 2
        """, (cod_empresa, date(ano, 1, 1), date(ano + 1, 1, 1)))
        gastos = {(r["cod_filial"], r["mes"]): r["gasto"] for r in cur.fetchall()}
        cur.execute("""
            SELECT cod_filial, mes, limite_gasto FROM suprimentos_orcamentos
            WHERE cod_empresa = %s AND ano = %s AND limite_gasto IS NOT NULL
        """, (cod_empresa, ano))
        limites = {(r["cod_filial"], r["mes"]): r["limite_gasto"] for r in cur.fetchall()}
    finally:
        cur.close()
        conn.close()

    def celula(gasto, limite):
        return {"gasto": gasto, "limite": limite,
                "estourou": gasto is not None and limite is not None and gasto > limite}

    def somar(valores):
        valores = [v for v in valores if v is not None]
        return sum(valores) if valores else None

    linhas = []
    for f in filiais:
        cod = f["cod_filial"]
        meses = [celula(gastos.get((cod, m)), limites.get((cod, m))) for m in range(1, 13)]
        if not f["ativo"] and all(c["gasto"] is None for c in meses):
            continue
        linhas.append({
            "cod_filial": cod, "nome_filial": f["nome_filial"], "meses": meses,
            "total": celula(somar(c["gasto"] for c in meses),
                            somar(c["limite"] for c in meses[:ultimo_mes])),
        })
    totais = [celula(somar(l["meses"][i]["gasto"] for l in linhas),
                     somar(l["meses"][i]["limite"] for l in linhas)) for i in range(12)]
    return render_template(
        "suprimentos/relatorio_anual_uso_consumo.html",
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano, anos=sorted(set(range(2026, hoje.year + 1)) | {ano}),
        nomes_meses=NOMES_MESES, linhas=linhas, totais=totais,
        total_ano=celula(somar(l["total"]["gasto"] for l in linhas),
                         somar(l["total"]["limite"] for l in linhas)),
        br=_valor_tela,
        url_voltar=url_for("suprimentos.menu_uso_consumo"),
    )


@suprimentos_bp.route("/uso-consumo/relatorio-anual/lancamentos")
@permissao_obrigatoria("SUPRIMENTOS", "RELATORIO_ANUAL_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def lancamentos_relatorio_anual():
    """Compras que formam um número do relatório. Sem `mes`, o ano inteiro;
    sem `filial`, todos os postos."""
    ano = request.args.get("ano", type=int)
    mes = request.args.get("mes", type=int)
    filial = request.args.get("filial", type=int)
    if not ano or not 2000 <= ano <= 2100 or (mes is not None and not 1 <= mes <= 12):
        return jsonify(ok=False), 400
    inicio, fim = _inicio_e_fim(ano, mes) if mes else (date(ano, 1, 1), date(ano + 1, 1, 1))
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT c.data, c.cod_filial, fi.nome_filial, fo.nome AS fornecedor, c.observacao, c.valor
            FROM suprimentos_compras c
            LEFT JOIN filiais fi ON fi.cod_empresa = c.cod_empresa AND fi.cod_filial::int = c.cod_filial
            LEFT JOIN suprimentos_fornecedores fo USING (id_suprimentos_fornecedor)
            WHERE c.cod_empresa = %s AND c.data >= %s AND c.data < %s
              AND (%s::int IS NULL OR c.cod_filial = %s)
            ORDER BY c.data, c.cod_filial, c.id_suprimentos_compra
        """, (str(session["cod_empresa"]).strip(), inicio, fim, filial, filial))
        compras = cur.fetchall()
    finally:
        cur.close()
        conn.close()
    return jsonify(ok=True, total=_valor_tela(sum(c["valor"] for c in compras)), lancamentos=[{
        "data": c["data"].strftime("%d/%m/%Y"),
        "posto": f"{c['cod_filial']} - {c['nome_filial'] or ''}",
        "fornecedor": c["fornecedor"] or "", "observacao": c["observacao"] or "",
        "valor": _valor_tela(c["valor"]),
    } for c in compras])
