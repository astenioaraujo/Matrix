"""Módulo Suprimentos."""
import io
import os
import re
import unicodedata
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from flask import Blueprint, flash, jsonify, redirect, render_template, request, session, url_for
from psycopg2.extras import RealDictCursor

from db import get_connection
from security_helpers import permissao_obrigatoria, usuario_filiais_ativas, usuario_tem_permissao
from services.imagem import _registrar_heif, reduzir_imagem_colada
from services.pdf_reducao import preparar_pdf_reduzido
from services.supabase_storage import deletar_arquivo, upload_arquivo, url_publica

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
        pode={"USO_CONSUMO": _pode("USO_CONSUMO"), "LUBRIFICANTES": _pode("LUBRIFICANTES")},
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


def _filiais_do_usuario():
    """Filiais de Uso e Consumo do usuário (usuarios_filiais): o gerente lança e
    vê só a dele, a Heloísa vê todas. None = sem recorte (superusuário)."""
    if session.get("tipo_global") == "superusuario":
        return None
    return [int(c) for c in usuario_filiais_ativas(
        session["id_usuario"], str(session["cod_empresa"]).strip())]


def _filial_liberada(filial):
    filiais = _filiais_do_usuario()
    return filiais is None or filial in filiais


# condição SQL do recorte; o parâmetro (a lista ou None) entra duas vezes
SQL_FILIAIS = "(%s::int[] IS NULL OR {}::int = ANY(%s::int[]))"

MESES_RETENCAO_NOTA_COMPRA = 6
APROVACAO_PADRAO = "Pré-aprovado pelo orçamento"


def _tirar_notas_vencidas(cur, cod_empresa):
    """Notas anexadas há mais de 6 meses saem do banco; devolve os arquivos, a
    apagar do Storage depois do commit. A compra fica. Poucas por vez, para não
    segurar a gravação de quem está lançando."""
    cur.execute("""
        WITH vencidas AS (
            SELECT id_suprimentos_compra, arquivo_nota FROM suprimentos_compras
            WHERE cod_empresa = %s AND arquivo_nota IS NOT NULL
              AND nota_em < now() - make_interval(months => %s)
            ORDER BY nota_em LIMIT 20 FOR UPDATE SKIP LOCKED)
        UPDATE suprimentos_compras c SET arquivo_nota = NULL
        FROM vencidas v WHERE c.id_suprimentos_compra = v.id_suprimentos_compra
        RETURNING v.arquivo_nota
    """, (cod_empresa, MESES_RETENCAO_NOTA_COMPRA))
    return [linha[0] for linha in cur.fetchall()]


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
    filiais = _filiais_do_usuario()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute(f"""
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
            WHERE f.cod_empresa = %s AND {SQL_FILIAIS.format("f.cod_filial")}
            ORDER BY f.cod_filial::int
        """, (ano, mes, cod_empresa, inicio, fim, cod_empresa, filiais, filiais))
        postos = cur.fetchall()
        cur.execute(f"""
            SELECT c.id_suprimentos_compra AS id_compra, c.cod_filial, c.data, c.valor,
                   c.arquivo_nota, c.nome_nota, c.aprovacao, c.observacao, c.nome_usuario, f.nome AS fornecedor,
                   SUM(c.valor) OVER (PARTITION BY c.cod_filial
                                      ORDER BY c.data, c.id_suprimentos_compra) AS acumulado
            FROM suprimentos_compras c
            LEFT JOIN suprimentos_fornecedores f USING (id_suprimentos_fornecedor)
            WHERE c.cod_empresa = %s AND c.data >= %s AND c.data < %s
              AND {SQL_FILIAIS.format("c.cod_filial")}
            ORDER BY c.data, c.id_suprimentos_compra
        """, (cod_empresa, inicio, fim, filiais, filiais))
        compras = cur.fetchall()
        # só os que têm compra: nome digitado errado e corrigido deixa de ser sugerido
        cur.execute(f"""
            SELECT f.nome FROM suprimentos_fornecedores f
            WHERE f.cod_empresa = %s AND f.ativo
              AND EXISTS (SELECT 1 FROM suprimentos_compras c
                          WHERE c.id_suprimentos_fornecedor = f.id_suprimentos_fornecedor
                            AND {SQL_FILIAIS.format("c.cod_filial")})
            ORDER BY f.chave
        """, (cod_empresa, filiais, filiais))
        fornecedores = [f["nome"] for f in cur.fetchall()]
    finally:
        cur.close()
        conn.close()

    por_cod = {p["cod_filial"]: p for p in postos}
    if filial not in por_cod:
        filial = None
    if len(postos) == 1:    # gerente de uma filial só: nada a escolher
        filial = postos[0]["cod_filial"]
    compras = [c for c in compras if filial is None or c["cod_filial"] == filial]
    for c in compras:
        posto = por_cod.get(c["cod_filial"], {})
        limite = posto.get("limite_gasto")
        c["nome_filial"] = posto.get("nome_filial", c["cod_filial"])
        c["limite"] = limite
        c["url_nota"] = url_publica(c["arquivo_nota"], bucket=BUCKET_NOTAS) if c["arquivo_nota"] else ""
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
        # mês que ainda não começou não cobra ninguém
        sem_compra=[p for p in postos if p["ativo"] and not p["qtd"]] if inicio <= hoje else [],
        total_compras=sum(c["valor"] for c in compras),
        total_limite=sum(p["limite_gasto"] or 0 for p in resumo),
        total_gasto=sum(p["gasto"] for p in resumo),
        data_sugerida=data_sugerida, hoje=hoje, br=_valor_tela,
        aprovacao_padrao=APROVACAO_PADRAO,
        pode_fornecedores=_pode("ORCAMENTO_USO_CONSUMO"),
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
    if not _filial_liberada(filial):
        return jsonify(ok=False), 403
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
        return falhar("Escolha a filial.", "cod_filial")
    if not _filial_liberada(filial):
        return falhar("Você não tem acesso a essa filial.", "cod_filial", 403)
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

    aprovacao = " ".join(request.form.get("aprovacao", "").split()) or None
    if aprovacao and len(aprovacao) > 120:
        return falhar("O texto da aprovação passa de 120 letras.", "aprovacao")

    nota = request.files.get("nota")
    caminho = nome_nota = nota_antiga = None
    vencidas = []
    gravou = False
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT 1 FROM filiais WHERE cod_empresa = %s AND cod_filial::int = %s",
                    (cod_empresa, filial))
        if not cur.fetchone():
            return falhar("Filial não encontrada.", "cod_filial")
        if texto_id:
            cur.execute("""
                SELECT cod_filial, arquivo_nota FROM suprimentos_compras
                WHERE id_suprimentos_compra = %s AND cod_empresa = %s FOR UPDATE
            """, (int(texto_id), cod_empresa))
            atual = cur.fetchone()
            if not atual or not _filial_liberada(atual[0]):
                return falhar("Esse lançamento não existe mais. Recarregue a tela.", status=404)
        if nota and nota.filename:
            try:
                caminho, nome_nota = _subir_nota(nota, cod_empresa)
            except ValueError as e:
                return falhar(str(e), "nota")
            except Exception:
                return falhar("Não foi possível enviar a nota. Nada foi gravado; tente de novo.", "nota", 502)
        id_fornecedor = _id_fornecedor(cur, cod_empresa, fornecedor, int(texto_id) if texto_id else None)
        if texto_id:
            cur.execute("""
                UPDATE suprimentos_compras
                   SET data = %s, cod_filial = %s, valor = %s, observacao = %s,
                       id_suprimentos_fornecedor = %s, aprovacao = %s, atualizado_em = now()
                 WHERE id_suprimentos_compra = %s
            """, (data, filial, valor, observacao, id_fornecedor, aprovacao, int(texto_id)))
            if caminho:
                nota_antiga = atual[1]
                cur.execute("""
                    UPDATE suprimentos_compras SET arquivo_nota = %s, nome_nota = %s, nota_em = now()
                    WHERE id_suprimentos_compra = %s
                """, (caminho, nome_nota, int(texto_id)))
        else:
            cur.execute("""
                INSERT INTO suprimentos_compras
                    (cod_empresa, cod_filial, data, valor, observacao, id_suprimentos_fornecedor,
                     id_usuario, nome_usuario, aprovacao, arquivo_nota, nome_nota, nota_em)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        CASE WHEN %s THEN now()::timestamp END)
            """, (cod_empresa, filial, data, valor, observacao, id_fornecedor,
                  session["id_usuario"], session.get("nome_usuario"), aprovacao, caminho, nome_nota, bool(caminho)))
        vencidas = _tirar_notas_vencidas(cur, cod_empresa)
        conn.commit()
        gravou = True
    finally:
        if not gravou:
            conn.rollback()
            _apagar_nota(caminho)
        cur.close()
        conn.close()
    for arquivo in [nota_antiga, *vencidas]:
        _apagar_nota(arquivo)
    flash("Compra alterada." if texto_id else "Compra lançada.", "success")
    filtro = request.form.get("filtro_filial", type=int)
    return jsonify(ok=True, url=url_for(
        "suprimentos.compras_uso_consumo", ano=data.year, mes=data.month, data=data.isoformat(),
        # gravou em outra filial: tira o filtro, senão a compra não apareceria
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
    filiais = _filiais_do_usuario()
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(f"""
            UPDATE suprimentos_compras SET data = %s, atualizado_em = now()
            WHERE id_suprimentos_compra = %s AND cod_empresa = %s
              AND {SQL_FILIAIS.format("cod_filial")}
        """, (data, id_compra, str(session["cod_empresa"]).strip(), filiais, filiais))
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
    filiais = _filiais_do_usuario()
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(f"""
            DELETE FROM suprimentos_compras
            WHERE id_suprimentos_compra = %s AND cod_empresa = %s
              AND {SQL_FILIAIS.format("cod_filial")}
            RETURNING arquivo_nota
        """, (id_compra, str(session["cod_empresa"]).strip(), filiais, filiais))
        removida = cur.fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    if removida:
        _apagar_nota(removida[0])
        flash("Compra excluída.", "success")
    else:
        flash("Esse lançamento não existe mais.", "error")
    ano, mes = _ler_periodo(request.form) or (None, None)
    return redirect(url_for("suprimentos.compras_uso_consumo", ano=ano, mes=mes,
                            filial=request.form.get("filial", type=int)))


@suprimentos_bp.route("/uso-consumo/fornecedores", methods=["GET", "POST"])
@permissao_obrigatoria("SUPRIMENTOS", "ORCAMENTO_USO_CONSUMO",
                       redirecionar_para="suprimentos.menu_suprimentos")
def fornecedores_uso_consumo():
    """Fornecedores sugeridos no lançamento. Excluir = parar de sugerir. Vale para
    a empresa toda, por isso é de quem cuida do orçamento, não do gerente."""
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

    liberadas = _filiais_do_usuario()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute(f"""
            SELECT cod_filial::int AS cod_filial, nome_filial, COALESCE(ativo, TRUE) AS ativo
            FROM filiais WHERE cod_empresa = %s AND {SQL_FILIAIS.format("cod_filial")}
            ORDER BY cod_filial::int
        """, (cod_empresa, liberadas, liberadas))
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
        "suprimentos/relatorio_anual.html",
        titulo="Uso e Consumo", com_limite=True, rotulo_ponta="FILIAL", todas_pontas="Todas as filiais",
        endpoint_lancamentos="suprimentos.lancamentos_relatorio_anual",
        colunas=[("data", "DATA"), ("posto", "FILIAL"), ("fornecedor", "FORNECEDOR"),
                 ("observacao", "OBSERVAÇÕES"), ("aprovacao", "APROVAÇÃO"), ("valor", "VALOR (R$)")],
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
    sem `filial`, todas as filiais do usuário."""
    ano = request.args.get("ano", type=int)
    mes = request.args.get("mes", type=int)
    filial = request.args.get("filial", type=int)
    if not ano or not 2000 <= ano <= 2100 or (mes is not None and not 1 <= mes <= 12):
        return jsonify(ok=False), 400
    inicio, fim = _inicio_e_fim(ano, mes) if mes else (date(ano, 1, 1), date(ano + 1, 1, 1))
    liberadas = _filiais_do_usuario()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute(f"""
            SELECT c.data, c.cod_filial, fi.nome_filial, fo.nome AS fornecedor, c.observacao, c.aprovacao, c.valor
            FROM suprimentos_compras c
            LEFT JOIN filiais fi ON fi.cod_empresa = c.cod_empresa AND fi.cod_filial::int = c.cod_filial
            LEFT JOIN suprimentos_fornecedores fo USING (id_suprimentos_fornecedor)
            WHERE c.cod_empresa = %s AND c.data >= %s AND c.data < %s
              AND (%s::int IS NULL OR c.cod_filial = %s)
              AND {SQL_FILIAIS.format("c.cod_filial")}
            ORDER BY c.data, c.cod_filial, c.id_suprimentos_compra
        """, (str(session["cod_empresa"]).strip(), inicio, fim, filial, filial,
              liberadas, liberadas))
        compras = cur.fetchall()
    finally:
        cur.close()
        conn.close()
    return jsonify(ok=True, total=_valor_tela(sum(c["valor"] for c in compras)), lancamentos=[{
        "data": c["data"].strftime("%d/%m/%Y"),
        "posto": f"{c['cod_filial']} - {c['nome_filial'] or ''}",
        "fornecedor": c["fornecedor"] or "", "observacao": c["observacao"] or "",
        "aprovacao": c["aprovacao"] or "", "valor": _valor_tela(c["valor"]),
    } for c in compras])


# ------------------------------------------------------------------
# LUBRIFICANTES
# ------------------------------------------------------------------

# campo da tela → (tipo no cadastro, coluna da compra, rótulo). As colunas entram
# no SQL daqui, nunca da tela.
CADASTROS_LUBRIFICANTES = {
    "fornecedor": ("FORNECEDOR", "id_fornecedor", "Fornecedor"),
    "produto": ("PRODUTO", "id_produto", "Produto"),
    "marca": ("MARCA", "id_marca", "Marca"),
}


@suprimentos_bp.route("/lubrificantes")
@permissao_obrigatoria("SUPRIMENTOS", "LUBRIFICANTES", redirecionar_para="suprimentos.menu_suprimentos")
def menu_lubrificantes():
    return render_template(
        "suprimentos/menu_lubrificantes.html",
        nome_empresa=session.get("nome_empresa", ""),
        pode={"COMPRAS": _pode("COMPRAS_LUBRIFICANTES"),
              "RECEBIMENTOS": _pode("RECEBIMENTOS_LUBRIFICANTES"),
              "RELATORIO_ANUAL": _pode("RELATORIO_ANUAL_LUBRIFICANTES")},
        url_voltar=url_for("suprimentos.menu_suprimentos"),
    )


@suprimentos_bp.route("/lubrificantes/compras")
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_LUBRIFICANTES", redirecionar_para="suprimentos.menu_suprimentos")
def compras_lubrificantes():
    """Compras do mês (pela data da compra), uma linha por produto, e o resumo por
    posto. Com `pendentes=1`, as entregas pendentes de qualquer mês."""
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = _hoje_br()
    ano, mes = _ler_periodo(request.args) or (hoje.year, hoje.month)
    inicio, fim = _inicio_e_fim(ano, mes)
    filial = request.args.get("filial", type=int)
    pendentes = request.args.get("pendentes") == "1"

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cod_filial::int AS cod_filial, nome_filial, COALESCE(ativo, TRUE) AS ativo
            FROM filiais WHERE cod_empresa = %s ORDER BY cod_filial::int
        """, (cod_empresa,))
        postos = cur.fetchall()
        cur.execute("""
            SELECT c.*, f.nome AS fornecedor, p.nome AS produto, m.nome AS marca,
                   c.valor_total / c.quantidade AS valor_unitario,
                   (c.data_entrega IS NULL OR c.data_entrega > %(hoje)s) AS pendente
            FROM suprimentos_lubrificantes_compras c
            JOIN suprimentos_lubrificantes_cadastros p ON p.id_lubrificante_cadastro = c.id_produto
            LEFT JOIN suprimentos_lubrificantes_cadastros f ON f.id_lubrificante_cadastro = c.id_fornecedor
            LEFT JOIN suprimentos_lubrificantes_cadastros m ON m.id_lubrificante_cadastro = c.id_marca
            WHERE c.cod_empresa = %(emp)s
              AND ((%(pend)s AND (data_entrega IS NULL OR data_entrega > %(hoje)s))
                   OR (NOT %(pend)s AND data_compra >= %(ini)s AND data_compra < %(fim)s))
            ORDER BY data_compra, id_lubrificante_compra
        """, {"hoje": hoje, "emp": cod_empresa, "pend": pendentes, "ini": inicio, "fim": fim})
        compras = cur.fetchall()
        cur.execute("""
            SELECT COUNT(*) AS qtd FROM suprimentos_lubrificantes_compras
            WHERE cod_empresa = %s AND (data_entrega IS NULL OR data_entrega > %s)
        """, (cod_empresa, hoje))
        qtd_pendentes = cur.fetchone()["qtd"]
        cur.execute("""
            SELECT k.id_lubrificante_cadastro AS id, k.tipo, k.nome,
                   (SELECT COUNT(*) FROM suprimentos_lubrificantes_compras c
                    WHERE c.cod_empresa = k.cod_empresa
                      AND k.id_lubrificante_cadastro IN (c.id_fornecedor, c.id_produto, c.id_marca)) AS usos
            FROM suprimentos_lubrificantes_cadastros k
            WHERE k.cod_empresa = %s ORDER BY k.chave
        """, (cod_empresa,))
        cadastros = cur.fetchall()
        sugestoes = {campo: [{"id": c["id"], "nome": c["nome"], "usos": c["usos"]} for c in cadastros if c["tipo"] == tipo]
                     for campo, (tipo, _, _) in CADASTROS_LUBRIFICANTES.items()}
    finally:
        cur.close()
        conn.close()

    por_cod = {p["cod_filial"]: p for p in postos}
    if filial not in por_cod:
        filial = None
    resumo = {}
    for c in compras:
        c["nome_filial"] = por_cod.get(c["cod_filial"], {}).get("nome_filial", c["cod_filial"])
        r = resumo.setdefault(c["cod_filial"], {
            "cod_filial": c["cod_filial"], "nome_filial": c["nome_filial"],
            "quantidade": 0, "valor": 0, "linhas": 0, "pendentes": 0})
        r["quantidade"] += c["quantidade"]
        r["valor"] += c["valor_total"]
        r["linhas"] += 1
        r["pendentes"] += c["pendente"]
    resumo = [resumo[k] for k in sorted(resumo)]
    compras = [c for c in compras if filial is None or c["cod_filial"] == filial]

    return render_template(
        "suprimentos/compras_lubrificantes.html",
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano, mes=mes, nomes_meses=NOMES_MESES,
        anos=sorted(set(range(2026, hoje.year + 2)) | {ano}),
        nav_anterior=(ano, mes - 1) if mes > 1 else (ano - 1, 12),
        nav_seguinte=(ano, mes + 1) if mes < 12 else (ano + 1, 1),
        postos=[p for p in postos if p["ativo"]], filial=filial,
        pendentes=pendentes, qtd_pendentes=qtd_pendentes,
        compras=compras, resumo=resumo, sugestoes=sugestoes,
        total={k: sum(r[k] for r in resumo) for k in ("quantidade", "valor", "linhas", "pendentes")},
        total_quantidade=sum(c["quantidade"] for c in compras),
        total_valor=sum(c["valor_total"] for c in compras),
        data_sugerida=hoje if inicio <= hoje < fim or inicio > hoje
        else date.fromordinal(fim.toordinal() - 1),
        hoje=hoje, br=_valor_tela, qtd=_quantidade_tela,
        url_voltar=url_for("suprimentos.menu_lubrificantes"),
    )


def _quantidade_tela(valor):
    """24.00 → '24'; 1.50 → '1,5'."""
    return _valor_tela(valor).rstrip("0").rstrip(",")


@suprimentos_bp.route("/lubrificantes/compras/salvar", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_LUBRIFICANTES", redirecionar_para="suprimentos.menu_suprimentos")
def salvar_compra_lubrificante():
    """Inclui ou edita uma linha. Responde JSON: na recusa a tela não perde o digitado."""
    cod_empresa = str(session["cod_empresa"]).strip()

    def falhar(erro, campo=None):
        return jsonify(ok=False, erro=erro, campo=campo), 400

    texto_id = (request.form.get("id_compra") or "").strip()
    if texto_id and not texto_id.isdigit():
        return falhar("Lançamento inválido. Recarregue a tela.")
    id_compra = int(texto_id) if texto_id else None
    data_compra = _data_iso(request.form.get("data_compra"))
    if not data_compra or data_compra.year < 2000:
        return falhar("Informe a data da compra.", "data_compra")
    if data_compra > _hoje_br():
        return falhar("A data da compra não pode ser futura.", "data_compra")
    data_entrega = _data_iso(request.form.get("data_entrega"))
    if (request.form.get("data_entrega") or "").strip() and not data_entrega:
        return falhar("Data da entrega inválida.", "data_entrega")
    if data_entrega and data_entrega < data_compra:
        return falhar("A entrega não pode ser antes da compra.", "data_entrega")
    if data_entrega and data_entrega.year > data_compra.year + 1:
        return falhar("Confira o ano da data da entrega.", "data_entrega")
    filial = request.form.get("cod_filial", type=int)
    if not filial:
        return falhar("Escolha o posto.", "cod_filial")
    if not (request.form.get("produto") or "").strip():
        return falhar("Informe o produto.", "produto")
    numeros = {}
    for campo, nome in (("quantidade", "a quantidade"), ("valor_total", "o valor total")):
        try:
            numeros[campo] = _valor_br(request.form.get(campo))
        except ValueError:
            return falhar(f"Confira {nome}: não é um número válido.", campo)
        if not numeros[campo]:
            return falhar(f"Informe {nome}.", campo)

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT 1 FROM filiais WHERE cod_empresa = %s AND cod_filial::int = %s",
                    (cod_empresa, filial))
        if not cur.fetchone():
            return falhar("Posto não encontrado.", "cod_filial")
        if id_compra:
            cur.execute("""
                SELECT c.id_recebimento, c.cod_filial, c.data_entrega, f.chave
                FROM suprimentos_lubrificantes_compras c
                LEFT JOIN suprimentos_lubrificantes_cadastros f
                       ON f.id_lubrificante_cadastro = c.id_fornecedor
                WHERE c.id_lubrificante_compra = %s AND c.cod_empresa = %s FOR UPDATE OF c
            """, (id_compra, cod_empresa))
            atual = cur.fetchone()
            if not atual:
                conn.rollback()
                return falhar("Esse lançamento não existe mais. Recarregue a tela.")
            # recebido com nota: posto, fornecedor e entrega são os da nota
            if atual[0] and (filial, data_entrega,
                             _chave_fornecedor(request.form.get("fornecedor") or "")) != (
                                 atual[1], atual[2], atual[3] or ""):
                conn.rollback()
                return falhar("Essa compra já foi recebida: para mudar posto, fornecedor ou "
                              "entrega, desfaça antes o recebimento em Registrar Recebimentos.")
        ids, novos = [], []
        for campo, (tipo, _, rotulo) in CADASTROS_LUBRIFICANTES.items():
            nome = " ".join((request.form.get(campo) or "").split())
            if not nome:
                ids.append(None)
                continue
            if len(nome) > 120 or not _chave_fornecedor(nome):
                conn.rollback()
                return falhar(f"{rotulo}: nome inválido.", campo)
            cur.execute("""
                SELECT id_lubrificante_cadastro FROM suprimentos_lubrificantes_cadastros
                WHERE cod_empresa = %s AND tipo = %s AND chave = %s
            """, (cod_empresa, tipo, _chave_fornecedor(nome)))
            achado = cur.fetchone()
            if achado:
                ids.append(achado[0])
            elif request.form.get("incluir_" + campo) == nome:
                cur.execute("""
                    INSERT INTO suprimentos_lubrificantes_cadastros (cod_empresa, tipo, nome, chave)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (cod_empresa, tipo, chave) DO UPDATE SET atualizado_em = now()
                    RETURNING id_lubrificante_cadastro
                """, (cod_empresa, tipo, nome, _chave_fornecedor(nome)))
                ids.append(cur.fetchone()[0])
            else:
                novos.append({"campo": campo, "rotulo": rotulo, "nome": nome})
        if novos:
            # nada é gravado até a pessoa confirmar que quer incluir no cadastro
            conn.rollback()
            return jsonify(ok=False, novos=novos), 409
        valores = (filial, data_compra, data_entrega, *ids,
                   numeros["quantidade"], numeros["valor_total"],
                   " ".join((request.form.get("observacao") or "").split()) or None)
        if id_compra:
            cur.execute("""
                UPDATE suprimentos_lubrificantes_compras
                   SET cod_filial = %s, data_compra = %s, data_entrega = %s, id_fornecedor = %s,
                       id_produto = %s, id_marca = %s, quantidade = %s, valor_total = %s,
                       observacao = %s, atualizado_em = now()
                 WHERE id_lubrificante_compra = %s AND cod_empresa = %s
            """, (*valores, id_compra, cod_empresa))
        else:
            cur.execute("""
                INSERT INTO suprimentos_lubrificantes_compras
                    (cod_filial, data_compra, data_entrega, id_fornecedor, id_produto, id_marca,
                     quantidade, valor_total, observacao, cod_empresa, id_usuario, nome_usuario)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (*valores, cod_empresa, session.get("id_usuario"), session.get("nome_usuario")))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    return jsonify(ok=True)


@suprimentos_bp.route("/lubrificantes/compras/<int:id_compra>/data", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_LUBRIFICANTES", redirecionar_para="suprimentos.menu_suprimentos")
def mudar_data_compra_lubrificante(id_compra):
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
            SELECT data_entrega FROM suprimentos_lubrificantes_compras
            WHERE id_lubrificante_compra = %s AND cod_empresa = %s FOR UPDATE
        """, (id_compra, str(session["cod_empresa"]).strip()))
        linha = cur.fetchone()
        if not linha:
            return jsonify(ok=False, erro="Esse lançamento não existe mais. Recarregue a tela."), 404
        if linha[0] and linha[0] < data:
            return jsonify(ok=False, erro="a compra não pode ficar depois da entrega ("
                           + linha[0].strftime("%d/%m/%Y") + ")."), 400
        cur.execute("""
            UPDATE suprimentos_lubrificantes_compras SET data_compra = %s, atualizado_em = now()
            WHERE id_lubrificante_compra = %s
        """, (data, id_compra))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    return jsonify(ok=True)


@suprimentos_bp.route("/lubrificantes/compras/<int:id_compra>/excluir", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_LUBRIFICANTES", redirecionar_para="suprimentos.menu_suprimentos")
def excluir_compra_lubrificante(id_compra):
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            DELETE FROM suprimentos_lubrificantes_compras
            WHERE id_lubrificante_compra = %s AND cod_empresa = %s AND id_recebimento IS NULL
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
        flash("Nada foi excluído: a compra já foi recebida (desfaça antes o recebimento) "
              "ou não existe mais.", "error")
    return redirect(url_for(
        "suprimentos.compras_lubrificantes", ano=request.form.get("ano"), mes=request.form.get("mes"),
        filial=request.form.get("filial") or None, pendentes=request.form.get("pendentes") or None))


@suprimentos_bp.route("/lubrificantes/cadastro/<int:id_cadastro>", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "COMPRAS_LUBRIFICANTES", redirecionar_para="suprimentos.menu_suprimentos")
def alterar_cadastro_lubrificante(id_cadastro):
    """Altera (`nome`) ou exclui (`excluir=1`, só sem compra) um fornecedor, produto ou marca.
    O nome novo vale em todas as compras. Se já existir outro com esse nome, os
    dois viram um só (`juntar=1`, depois de perguntar)."""
    cod_empresa = str(session["cod_empresa"]).strip()
    conn = get_connection()
    cur = conn.cursor()

    def falhar(erro, status=400, **extra):
        conn.rollback()
        return jsonify(ok=False, erro=erro, **extra), status

    try:
        cur.execute("""
            SELECT tipo, chave FROM suprimentos_lubrificantes_cadastros
            WHERE id_lubrificante_cadastro = %s AND cod_empresa = %s FOR UPDATE
        """, (id_cadastro, cod_empresa))
        linha = cur.fetchone()
        if not linha:
            return falhar("Esse nome não existe mais no cadastro. Recarregue a tela.", 404)
        tipo, chave_atual = linha
        coluna = next(c for t, c, _ in CADASTROS_LUBRIFICANTES.values() if t == tipo)
        cur.execute(f"SELECT COUNT(*) FROM suprimentos_lubrificantes_compras WHERE {coluna} = %s",
                    (id_cadastro,))
        usos = cur.fetchone()[0]

        if request.form.get("excluir") == "1":
            if usos:
                return falhar("Tem compra lançada com esse nome: não pode ser excluído.", 409)
            cur.execute("DELETE FROM suprimentos_lubrificantes_cadastros WHERE id_lubrificante_cadastro = %s",
                        (id_cadastro,))
            conn.commit()
            return jsonify(ok=True, usos=usos)

        nome = " ".join((request.form.get("nome") or "").split())
        chave = _chave_fornecedor(nome)
        if not chave or len(nome) > 120:
            return falhar("Informe o nome novo.")
        if chave != chave_atual:
            cur.execute("""
                SELECT id_lubrificante_cadastro, nome FROM suprimentos_lubrificantes_cadastros
                WHERE cod_empresa = %s AND tipo = %s AND chave = %s FOR UPDATE
            """, (cod_empresa, tipo, chave))
            outro = cur.fetchone()
            if outro and request.form.get("juntar") != "1":
                return falhar("Já existe.", 409, existente=outro[1], usos=usos)
            if outro:
                cur.execute(f"""
                    UPDATE suprimentos_lubrificantes_compras SET {coluna} = %s, atualizado_em = now()
                    WHERE {coluna} = %s
                """, (outro[0], id_cadastro))
                cur.execute("DELETE FROM suprimentos_lubrificantes_cadastros WHERE id_lubrificante_cadastro = %s",
                            (id_cadastro,))
                id_cadastro = outro[0]
        cur.execute("""
            UPDATE suprimentos_lubrificantes_cadastros
               SET nome = %s, chave = %s, atualizado_em = now()
             WHERE id_lubrificante_cadastro = %s
        """, (nome, chave, id_cadastro))
        conn.commit()
        return jsonify(ok=True, nome=nome, usos=usos)
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


# ---- registrar recebimentos

BUCKET_NOTAS = "suprimentos-notas"
EXTENSOES_NOTA = {".pdf", ".jpg", ".jpeg", ".png", ".webp", ".heic", ".heif"}
MAX_BYTES_NOTA = 20 * 1024 * 1024
SQL_PENDENTE_LUBRIFICANTE = "id_recebimento IS NULL AND (data_entrega IS NULL OR data_entrega > %(hoje)s)"


def _subir_nota(arquivo, cod_empresa):
    """Reduz a nota (foto ou PDF) e a envia ao Storage. Devolve (caminho, nome),
    ou ValueError com a mensagem para a tela."""
    nome = os.path.basename(arquivo.filename or "")[:150]
    extensao = os.path.splitext(nome)[1].lower()
    if extensao not in EXTENSOES_NOTA:
        raise ValueError("A nota precisa ser foto (JPG, PNG, HEIC) ou PDF.")
    dados = arquivo.read(MAX_BYTES_NOTA + 1)
    if not dados:
        raise ValueError("O arquivo da nota está vazio.")
    if len(dados) > MAX_BYTES_NOTA:
        raise ValueError("O arquivo da nota passa de 20 MB.")
    if extensao == ".pdf":
        if b"%PDF" not in dados[:1024]:
            raise ValueError("Esse arquivo não é um PDF válido.")
        arquivo.stream.seek(0)
        with preparar_pdf_reduzido(arquivo, nome) as (caminho, _, _, _):
            with open(caminho, "rb") as fh:
                return upload_arquivo(fh, "nota.pdf", cod_empresa, bucket=BUCKET_NOTAS), nome
    _registrar_heif()
    try:
        from PIL import Image
        with Image.open(io.BytesIO(dados)) as imagem:
            imagem.verify()
    except Exception:
        raise ValueError("Não foi possível abrir essa imagem. Tente outra foto ou o PDF da nota.")
    dados, extensao = reduzir_imagem_colada(dados, extensao)
    return upload_arquivo(io.BytesIO(dados), "nota" + extensao, cod_empresa,
                          bucket=BUCKET_NOTAS), nome


def _apagar_nota(caminho):
    if caminho:
        try:
            deletar_arquivo(caminho, bucket=BUCKET_NOTAS)
        except Exception:
            pass    # sobra um arquivo no Storage; o registro já está certo


@suprimentos_bp.route("/lubrificantes/recebimentos")
@permissao_obrigatoria("SUPRIMENTOS", "RECEBIMENTOS_LUBRIFICANTES",
                       redirecionar_para="suprimentos.menu_suprimentos")
def recebimentos_lubrificantes():
    """Pedidos pendentes (de qualquer mês) e os recebimentos do mês da data."""
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = _hoje_br()
    data = _data_iso(request.args.get("data")) or hoje
    if data > hoje or data.year < 2000:
        data = hoje
    inicio, fim = _inicio_e_fim(data.year, data.month)
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute(f"""
            SELECT c.id_lubrificante_compra AS id, c.cod_filial, fi.nome_filial, c.data_compra,
                   c.data_entrega, c.id_fornecedor, f.nome AS fornecedor, p.nome AS produto,
                   m.nome AS marca, c.quantidade, c.valor_total
            FROM suprimentos_lubrificantes_compras c
            JOIN suprimentos_lubrificantes_cadastros p ON p.id_lubrificante_cadastro = c.id_produto
            LEFT JOIN suprimentos_lubrificantes_cadastros f ON f.id_lubrificante_cadastro = c.id_fornecedor
            LEFT JOIN suprimentos_lubrificantes_cadastros m ON m.id_lubrificante_cadastro = c.id_marca
            LEFT JOIN filiais fi ON fi.cod_empresa = c.cod_empresa AND fi.cod_filial::int = c.cod_filial
            WHERE c.cod_empresa = %(emp)s AND {SQL_PENDENTE_LUBRIFICANTE}
            ORDER BY c.cod_filial, f.chave NULLS LAST, c.data_compra, c.id_lubrificante_compra
        """, {"emp": cod_empresa, "hoje": hoje})
        pendentes = cur.fetchall()
        cur.execute("""
            SELECT r.id_lubrificante_recebimento AS id, r.data, r.cod_filial, fi.nome_filial, r.valor,
                   r.arquivo, r.nome_arquivo, r.nome_usuario, MAX(f.nome) AS fornecedor,
                   SUM(c.valor_total) AS valor_pedido,
                   ARRAY_AGG(p.nome ORDER BY c.id_lubrificante_compra) AS produtos,
                   ARRAY_AGG(c.quantidade ORDER BY c.id_lubrificante_compra) AS quantidades
            FROM suprimentos_lubrificantes_recebimentos r
            JOIN suprimentos_lubrificantes_compras c ON c.id_recebimento = r.id_lubrificante_recebimento
            JOIN suprimentos_lubrificantes_cadastros p ON p.id_lubrificante_cadastro = c.id_produto
            LEFT JOIN suprimentos_lubrificantes_cadastros f ON f.id_lubrificante_cadastro = c.id_fornecedor
            LEFT JOIN filiais fi ON fi.cod_empresa = r.cod_empresa AND fi.cod_filial::int = r.cod_filial
            WHERE r.cod_empresa = %s AND r.data >= %s AND r.data < %s
            GROUP BY r.id_lubrificante_recebimento, fi.nome_filial
            ORDER BY r.data, r.id_lubrificante_recebimento
        """, (cod_empresa, inicio, fim))
        recebimentos = cur.fetchall()
    finally:
        cur.close()
        conn.close()
    for r in recebimentos:
        r["itens"] = ", ".join(f"{p} ({_quantidade_tela(q)})" for p, q in zip(r["produtos"], r["quantidades"]))
        r["diferenca"] = r["valor"] - r["valor_pedido"]
        r["url"] = url_publica(r["arquivo"], bucket=BUCKET_NOTAS) if r["arquivo"] else ""
    return render_template(
        "suprimentos/recebimentos_lubrificantes.html",
        nome_empresa=session.get("nome_empresa", ""),
        data=data, hoje=hoje, rotulo_mes=f"{NOMES_MESES[data.month - 1]}/{data.year}",
        pendentes=pendentes, recebimentos=recebimentos,
        total_pedido=sum(r["valor_pedido"] for r in recebimentos),
        total_valor=sum(r["valor"] for r in recebimentos),
        br=_valor_tela, qtd=_quantidade_tela,
        url_voltar=url_for("suprimentos.menu_lubrificantes"),
    )


@suprimentos_bp.route("/lubrificantes/recebimentos/salvar", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "RECEBIMENTOS_LUBRIFICANTES",
                       redirecionar_para="suprimentos.menu_suprimentos")
def salvar_recebimento_lubrificante():
    """Recebe os pedidos marcados com uma nota: grava o valor, guarda a nota
    reduzida e põe a data do recebimento como entrega. Responde JSON."""
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = _hoje_br()

    def falhar(erro, campo=None):
        return jsonify(ok=False, erro=erro, campo=campo), 400

    data = _data_iso(request.form.get("data"))
    if not data or data.year < 2000:
        return falhar("Informe a data do recebimento.", "data")
    if data > hoje:
        return falhar("A data do recebimento não pode ser futura.", "data")
    ids = sorted({int(i) for i in request.form.getlist("pedido") if i.isdigit()})
    if not ids:
        return falhar("Marque o pedido que chegou.")
    try:
        valor = _valor_br(request.form.get("valor"))
    except ValueError:
        return falhar("Confira o valor: não é um número válido.", "valor")
    if not valor:
        return falhar("Informe o valor da nota.", "valor")

    caminho = nome_arquivo = None
    gravou = False
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(f"""
            SELECT cod_filial, id_fornecedor, data_compra FROM suprimentos_lubrificantes_compras
            WHERE cod_empresa = %(emp)s AND id_lubrificante_compra = ANY(%(ids)s)
              AND {SQL_PENDENTE_LUBRIFICANTE}
            ORDER BY id_lubrificante_compra FOR UPDATE
        """, {"emp": cod_empresa, "ids": ids, "hoje": hoje})
        pedidos = cur.fetchall()
        if len(pedidos) != len(ids):
            return falhar("Algum pedido marcado já foi recebido ou não existe mais. Recarregue a tela.")
        if len({p[:2] for p in pedidos}) > 1:
            return falhar("Uma nota é de um posto e de um fornecedor só. Registre os outros separado.")
        if max(p[2] for p in pedidos) > data:
            return falhar("Há pedido comprado depois da data do recebimento.", "data")
        arquivo = request.files.get("nota")
        if arquivo and arquivo.filename:
            try:
                caminho, nome_arquivo = _subir_nota(arquivo, cod_empresa)
            except ValueError as e:
                return falhar(str(e), "nota")
            except Exception:
                return falhar("Não foi possível enviar a nota. Nada foi gravado; tente de novo.", "nota")
        cur.execute("""
            INSERT INTO suprimentos_lubrificantes_recebimentos
                (cod_empresa, cod_filial, data, valor, arquivo, nome_arquivo, id_usuario, nome_usuario)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id_lubrificante_recebimento
        """, (cod_empresa, pedidos[0][0], data, valor, caminho, nome_arquivo,
              session.get("id_usuario"), session.get("nome_usuario")))
        cur.execute("""
            UPDATE suprimentos_lubrificantes_compras
               SET id_recebimento = %s, data_entrega = %s, atualizado_em = now()
             WHERE cod_empresa = %s AND id_lubrificante_compra = ANY(%s)
        """, (cur.fetchone()[0], data, cod_empresa, ids))
        conn.commit()
        gravou = True
    finally:
        if not gravou:
            conn.rollback()
            _apagar_nota(caminho)
        cur.close()
        conn.close()
    return jsonify(ok=True)


@suprimentos_bp.route("/lubrificantes/recebimentos/<int:id_recebimento>/nota", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "RECEBIMENTOS_LUBRIFICANTES",
                       redirecionar_para="suprimentos.menu_suprimentos")
def anexar_nota_lubrificante(id_recebimento):
    """Anexa a nota que faltou, ou troca a que está lá."""
    cod_empresa = str(session["cod_empresa"]).strip()
    arquivo = request.files.get("nota")
    if not arquivo or not arquivo.filename:
        return jsonify(ok=False, erro="Escolha o arquivo da nota."), 400
    novo = None
    gravou = False
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT arquivo FROM suprimentos_lubrificantes_recebimentos
            WHERE id_lubrificante_recebimento = %s AND cod_empresa = %s FOR UPDATE
        """, (id_recebimento, cod_empresa))
        linha = cur.fetchone()
        if not linha:
            return jsonify(ok=False, erro="Esse recebimento não existe mais. Recarregue a tela."), 404
        try:
            novo, nome = _subir_nota(arquivo, cod_empresa)
        except ValueError as e:
            return jsonify(ok=False, erro=str(e)), 400
        except Exception:
            return jsonify(ok=False, erro="Não foi possível enviar a nota. Tente de novo."), 502
        cur.execute("""
            UPDATE suprimentos_lubrificantes_recebimentos
               SET arquivo = %s, nome_arquivo = %s, atualizado_em = now()
             WHERE id_lubrificante_recebimento = %s
        """, (novo, nome, id_recebimento))
        conn.commit()
        gravou = True
    finally:
        if not gravou:
            conn.rollback()
            _apagar_nota(novo)
        cur.close()
        conn.close()
    _apagar_nota(linha[0])
    return jsonify(ok=True)


@suprimentos_bp.route("/lubrificantes/recebimentos/<int:id_recebimento>/desfazer", methods=["POST"])
@permissao_obrigatoria("SUPRIMENTOS", "RECEBIMENTOS_LUBRIFICANTES",
                       redirecionar_para="suprimentos.menu_suprimentos")
def desfazer_recebimento_lubrificante(id_recebimento):
    """Apaga o recebimento e a nota; os pedidos voltam a pendentes, sem data."""
    cod_empresa = str(session["cod_empresa"]).strip()
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            UPDATE suprimentos_lubrificantes_compras
               SET id_recebimento = NULL, data_entrega = NULL, atualizado_em = now()
             WHERE id_recebimento = %s AND cod_empresa = %s
        """, (id_recebimento, cod_empresa))
        cur.execute("""
            DELETE FROM suprimentos_lubrificantes_recebimentos
            WHERE id_lubrificante_recebimento = %s AND cod_empresa = %s RETURNING arquivo
        """, (id_recebimento, cod_empresa))
        linha = cur.fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    if linha:
        _apagar_nota(linha[0])
        flash("Recebimento desfeito: os pedidos voltaram para os pendentes.", "success")
    else:
        flash("Esse recebimento já não existia.", "error")
    return redirect(url_for("suprimentos.recebimentos_lubrificantes", data=request.form.get("data")))


@suprimentos_bp.route("/lubrificantes/relatorio-anual")
@permissao_obrigatoria("SUPRIMENTOS", "RELATORIO_ANUAL_LUBRIFICANTES",
                       redirecionar_para="suprimentos.menu_suprimentos")
def relatorio_anual_lubrificantes():
    """Total comprado por posto e mês, pela data da compra (não há limite)."""
    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = _hoje_br()
    ano = request.args.get("ano", type=int)
    if not ano or not 2000 <= ano <= 2100:
        ano = hoje.year
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cod_filial::int AS cod_filial, nome_filial, COALESCE(ativo, TRUE) AS ativo
            FROM filiais WHERE cod_empresa = %s ORDER BY cod_filial::int
        """, (cod_empresa,))
        filiais = cur.fetchall()
        cur.execute("""
            SELECT cod_filial, EXTRACT(MONTH FROM data_compra)::int AS mes,
                   SUM(valor_total) AS gasto, SUM(quantidade) AS quantidade, COUNT(*) AS linhas
            FROM suprimentos_lubrificantes_compras
            WHERE cod_empresa = %s AND data_compra >= %s AND data_compra < %s
            GROUP BY 1, 2
        """, (cod_empresa, date(ano, 1, 1), date(ano + 1, 1, 1)))
        compras = {(r["cod_filial"], r["mes"]): r for r in cur.fetchall()}
    finally:
        cur.close()
        conn.close()

    vazia = {"gasto": None, "quantidade": 0, "linhas": 0, "limite": None}

    def somar(celulas):
        celulas = [c for c in celulas if c["linhas"]]
        if not celulas:
            return vazia
        return {**vazia, **{k: sum(c[k] for c in celulas) for k in ("gasto", "quantidade", "linhas")}}

    linhas = []
    for f in filiais:
        meses = [{**vazia, **compras.get((f["cod_filial"], m), {})} for m in range(1, 13)]
        total = somar(meses)
        if f["ativo"] or total["linhas"]:
            linhas.append({"cod_filial": f["cod_filial"], "nome_filial": f["nome_filial"],
                           "meses": meses, "total": total})
    return render_template(
        "suprimentos/relatorio_anual.html",
        titulo="Lubrificantes", com_limite=False,
        endpoint_lancamentos="suprimentos.lancamentos_relatorio_lubrificantes",
        colunas=[("data", "COMPRA"), ("entrega", "ENTREGA"), ("posto", "POSTO"),
                 ("fornecedor", "FORNECEDOR"), ("produto", "PRODUTO"), ("marca", "MARCA"),
                 ("quantidade", "QTD."), ("unitario", "UNITÁRIO (R$)"), ("valor", "TOTAL (R$)")],
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano, anos=sorted(set(range(2026, hoje.year + 1)) | {ano}),
        nomes_meses=NOMES_MESES, linhas=linhas,
        totais=[somar(l["meses"][i] for l in linhas) for i in range(12)],
        total_ano=somar(l["total"] for l in linhas),
        br=_valor_tela, qtd=_quantidade_tela,
        url_voltar=url_for("suprimentos.menu_lubrificantes"),
    )


@suprimentos_bp.route("/lubrificantes/relatorio-anual/lancamentos")
@permissao_obrigatoria("SUPRIMENTOS", "RELATORIO_ANUAL_LUBRIFICANTES",
                       redirecionar_para="suprimentos.menu_suprimentos")
def lancamentos_relatorio_lubrificantes():
    """Compras que formam um número do relatório. Sem `mes`, o ano inteiro;
    sem `filial`, todos os postos."""
    ano = request.args.get("ano", type=int)
    mes = request.args.get("mes", type=int)
    filial = request.args.get("filial", type=int)
    if not ano or not 2000 <= ano <= 2100 or (mes is not None and not 1 <= mes <= 12):
        return jsonify(ok=False), 400
    inicio, fim = _inicio_e_fim(ano, mes) if mes else (date(ano, 1, 1), date(ano + 1, 1, 1))
    hoje = _hoje_br()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT c.*, fi.nome_filial, f.nome AS fornecedor, p.nome AS produto, m.nome AS marca
            FROM suprimentos_lubrificantes_compras c
            JOIN suprimentos_lubrificantes_cadastros p ON p.id_lubrificante_cadastro = c.id_produto
            LEFT JOIN suprimentos_lubrificantes_cadastros f ON f.id_lubrificante_cadastro = c.id_fornecedor
            LEFT JOIN suprimentos_lubrificantes_cadastros m ON m.id_lubrificante_cadastro = c.id_marca
            LEFT JOIN filiais fi ON fi.cod_empresa = c.cod_empresa AND fi.cod_filial::int = c.cod_filial
            WHERE c.cod_empresa = %s AND c.data_compra >= %s AND c.data_compra < %s
              AND (%s::int IS NULL OR c.cod_filial = %s)
            ORDER BY c.data_compra, c.cod_filial, c.id_lubrificante_compra
        """, (str(session["cod_empresa"]).strip(), inicio, fim, filial, filial))
        compras = cur.fetchall()
    finally:
        cur.close()
        conn.close()

    def entrega(d):
        if not d:
            return "Pendente"
        return ("Prevista " if d > hoje else "") + d.strftime("%d/%m/%Y")

    return jsonify(ok=True, total=_valor_tela(sum(c["valor_total"] for c in compras)), lancamentos=[{
        "data": c["data_compra"].strftime("%d/%m/%Y"), "entrega": entrega(c["data_entrega"]),
        "posto": f"{c['cod_filial']} - {c['nome_filial'] or ''}",
        "fornecedor": c["fornecedor"] or "", "produto": c["produto"], "marca": c["marca"] or "",
        "quantidade": _quantidade_tela(c["quantidade"]),
        "unitario": _valor_tela(c["valor_total"] / c["quantidade"]),
        "valor": _valor_tela(c["valor_total"]),
    } for c in compras])
