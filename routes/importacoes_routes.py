import os
import re
import subprocess
import tempfile
import traceback
import uuid
from decimal import Decimal

from flask import Blueprint, render_template, request, redirect, url_for, session, jsonify
from psycopg2.extras import RealDictCursor

from db import get_connection
from services import saldos_iniciais_fluxo_service as saldos_iniciais
from services.trava_financeiro_service import barrar_sem_permissao
from importa_web_postos import (
    Importa_Web_Postos,
    Importa_Web_Postos_Arquivos,
    classificar_lancamentos_importados,
    propagar_classificacao_detalhamento,
)

importacoes_bp = Blueprint("importacoes", __name__)
importacoes_bp.before_request(barrar_sem_permissao)

IMPORT_PROGRESS = {}

TOTAL_HISTORICO_IMPORTACOES = 20


def registrar_historico_importacao(conn, cod_empresa, tipo_importacao, total_registros):
    """Grava uma linha no histórico de importações do Fluxo de Caixa.

    Chamada depois do commit de cada importação bem-sucedida — se a gravação
    do histórico falhar, não deve desfazer a importação que já foi concluída.
    """
    cur = conn.cursor()
    try:
        cur.execute("""
            INSERT INTO importacoes_historico
                (cod_empresa, id_usuario, nome_usuario, tipo_importacao, total_registros)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            cod_empresa,
            session.get("id_usuario"),
            session.get("nome_usuario"),
            tipo_importacao,
            total_registros,
        ))
        conn.commit()
    except Exception:
        conn.rollback()
        traceback.print_exc()
    finally:
        cur.close()


@importacoes_bp.route("/importacoes")
def listar_importacoes():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    somente_pendentes = (request.args.get("somente_pendentes") or "").strip() == "1"

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT COUNT(*)
            FROM importacoes
            WHERE cod_empresa = %s
        """, (session["cod_empresa"],))
        total_registros = cur.fetchone()["count"]

        cur.execute("""
            SELECT COUNT(*)
            FROM importacoes
            WHERE cod_empresa = %s
              AND (grupo IS NULL OR conta IS NULL)
        """, (session["cod_empresa"],))
        total_pendentes = cur.fetchone()["count"]

        where_extra = ""
        params = [session["cod_empresa"]]

        if somente_pendentes:
            where_extra = "AND (grupo IS NULL OR conta IS NULL)"

        cur.execute(f"""
            SELECT
                id_lancamento,
                cod_filial,
                nome_filial,
                ano,
                mes,
                data,
                historico,
                valor,
                grupo,
                conta,
                descricao_conta,
                complemento
            FROM importacoes
            WHERE cod_empresa = %s
              {where_extra}
            ORDER BY ano, mes, cod_filial, historico
        """, params)

        rows = cur.fetchall()
        colnames = [d[0] for d in cur.description if d[0] != "id_lancamento"]

        # seletores do modal "criar classificação automática" (só no filtro de pendentes)
        opcoes_grupos = []
        opcoes_contas = []

        if somente_pendentes:
            cur.execute("""
                SELECT cod_grupo, COALESCE(descricao, abreviatura) AS descricao
                FROM grupos_gerenciais
                ORDER BY cod_grupo
            """)
            opcoes_grupos = cur.fetchall()

            cur.execute("""
                SELECT cod_grupo, cod_conta, COALESCE(descricao, '') AS descricao
                FROM contas_gerenciais
                WHERE cod_empresa = %s
                ORDER BY cod_grupo, cod_conta
            """, (session["cod_empresa"],))
            opcoes_contas = cur.fetchall()

        total_valor_importacoes = Decimal("0")
        totais_filial = {}

        for row in rows:
            valor = Decimal(str(row["valor"] or 0))

            total_valor_importacoes += valor

            chave = (
                row["cod_filial"],
                row["nome_filial"],
                row["ano"],
                row["mes"],
            )

            if chave not in totais_filial:
                totais_filial[chave] = Decimal("0")

            totais_filial[chave] += valor

    finally:
        cur.close()
        conn.close()

    mensagem = session.pop("mensagem_importacoes", "")
    erro = session.pop("erro_importacoes", "")

    return render_template(
        "importacoes.html",
        rows=rows,
        colnames=colnames,
        totais_filial=totais_filial,
        total_valor_importacoes=total_valor_importacoes,
        total_registros=total_registros,
        total_pendentes=total_pendentes,
        somente_pendentes=somente_pendentes,
        opcoes_grupos=opcoes_grupos,
        opcoes_contas=opcoes_contas,
        mensagem=mensagem,
        erro=erro,
        empresa_ativa=session["cod_empresa"],
        nome_empresa_ativa=session["nome_empresa"],
        url_voltar=url_for("financeiro.menu_fluxo_caixa"),
        texto_voltar="← Voltar"
    )


@importacoes_bp.route("/importacoes/historico")
def historico_importacoes():
    if "cod_empresa" not in session:
        return jsonify({"ok": False, "erro": "Sessão expirada."}), 401

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT
                criado_em,
                nome_usuario,
                tipo_importacao,
                total_registros
            FROM importacoes_historico
            WHERE cod_empresa = %s
            ORDER BY criado_em DESC
            LIMIT %s
        """, (session["cod_empresa"], TOTAL_HISTORICO_IMPORTACOES))

        itens = [
            {
                "data": row["criado_em"].strftime("%d/%m/%Y"),
                "hora": row["criado_em"].strftime("%H:%M"),
                "nome_usuario": row["nome_usuario"] or "—",
                "tipo_importacao": row["tipo_importacao"],
                "total_registros": row["total_registros"],
            }
            for row in cur.fetchall()
        ]

        return jsonify({"ok": True, "itens": itens})
    except Exception as e:
        return jsonify({"ok": False, "erro": str(e)}), 500
    finally:
        cur.close()


# ---------------------------------------------------------------
# IMPORTACAO DO PDF
# ---------------------------------------------------------------

@importacoes_bp.route("/importacoes/pdf", methods=["GET", "POST"])
def importar_pdf_fluxo_caixa():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    mensagem = ""
    erro = ""
    resultado_pdf = None

    if request.method == "POST":
        try:
            arquivo = request.files.get("arquivo")

            if not arquivo:
                raise ValueError("Selecione um arquivo PDF.")

            from importa_web_postos import Importa_Fluxo_Caixa_PDF

            resultado_pdf = Importa_Fluxo_Caixa_PDF(
                arquivo_pdf=arquivo,
                cod_empresa_fixo=session["cod_empresa"]
            )

            registrar_historico_importacao(
                get_connection(),
                session["cod_empresa"],
                "PDF WebPostos",
                resultado_pdf.get("total_importado", 0),
            )

            mensagem = "Importação do PDF concluída. Confira abaixo a auditoria por filial/mês."

        except Exception as e:
            erro = str(e)

    return render_template(
        "importar_pdf.html",
        mensagem=mensagem,
        erro=erro,
        resultado_pdf=resultado_pdf,
        empresa_ativa=session["cod_empresa"],
        nome_empresa_ativa=session["nome_empresa"],
        url_voltar=url_for("importacoes.listar_importacoes"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------------------------------
# IMPORTACAO DO PDF ANALITICO
# ---------------------------------------------------------------

# O PDF fica guardado entre a pergunta "ignorar filiais sem cadastro?" e a
# confirmacao, para nao pedir o upload de novo (mesmo padrao da importacao de
# abastecimentos).
PASTA_TMP_PDF_ANALITICO = os.path.join(tempfile.gettempdir(), "matrix_pdf_analitico")


@importacoes_bp.route("/importacoes/pdf-analitico", methods=["GET", "POST"])
def importar_pdf_fluxo_caixa_analitico():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    mensagem = ""
    erro = ""
    resultado_pdf = None
    confirmar_filiais = None

    if request.method == "POST":
        from importa_web_postos import (
            Importa_Fluxo_Caixa_PDF_Analitico,
            FiliaisNaoCadastradas,
        )

        token = (request.form.get("token") or "").strip()
        acao = (request.form.get("acao") or "").strip()
        caminho_tmp = None
        manter_tmp = False

        try:
            if token:
                if not re.fullmatch(r"[a-f0-9]{32}\.pdf", token):
                    raise ValueError("Arquivo da confirmação inválido. Envie o PDF de novo.")

                caminho_tmp = os.path.join(PASTA_TMP_PDF_ANALITICO, token)

                if not os.path.exists(caminho_tmp):
                    caminho_tmp = None
                    raise ValueError("O arquivo enviado expirou. Envie o PDF de novo.")

                nome_arquivo = (request.form.get("nome_arquivo") or token).strip()
            else:
                arquivo = request.files.get("arquivo")

                if not arquivo or not arquivo.filename:
                    raise ValueError("Selecione um arquivo PDF.")

                nome_arquivo = arquivo.filename
                os.makedirs(PASTA_TMP_PDF_ANALITICO, exist_ok=True)
                token = f"{uuid.uuid4().hex}.pdf"
                caminho_tmp = os.path.join(PASTA_TMP_PDF_ANALITICO, token)
                arquivo.save(caminho_tmp)

            if acao == "cancelar":
                mensagem = "Importação cancelada. Nada foi gravado."
            else:
                ignorar = (
                    request.form.getlist("ignorar_filial")
                    if acao == "ignorar_filiais" else []
                )

                try:
                    resultado_pdf = Importa_Fluxo_Caixa_PDF_Analitico(
                        cod_empresa_fixo=session["cod_empresa"],
                        caminho_pdf=caminho_tmp,
                        ignorar_filiais=ignorar,
                    )
                except FiliaisNaoCadastradas as e:
                    manter_tmp = True
                    confirmar_filiais = {
                        "nomes": e.nomes,
                        "token": token,
                        "nome_arquivo": nome_arquivo,
                    }
                else:
                    registrar_historico_importacao(
                        get_connection(),
                        session["cod_empresa"],
                        "PDF WebPostos Analítico",
                        resultado_pdf.get("total_importado", 0),
                    )

                    mensagem = (
                        "Importação do PDF analítico concluída. "
                        "Confira abaixo a conferência do detalhamento."
                    )

        except Exception as e:
            erro = str(e)

        finally:
            if caminho_tmp and not manter_tmp and os.path.exists(caminho_tmp):
                os.remove(caminho_tmp)

    return render_template(
        "importar_pdf_analitico.html",
        mensagem=mensagem,
        erro=erro,
        resultado_pdf=resultado_pdf,
        confirmar_filiais=confirmar_filiais,
        empresa_ativa=session["cod_empresa"],
        nome_empresa_ativa=session["nome_empresa"],
        url_voltar=url_for("importacoes.listar_importacoes"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------------------------------
# IMPORTACAO DO CSV O CLOSET
# ---------------------------------------------------------------

@importacoes_bp.route("/importacoes/csv-ocloset", methods=["GET", "POST"])
def importar_csv_ocloset():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    mensagem = ""
    erro = ""
    resultado = None

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cod_filial, nome_filial
            FROM filiais
            WHERE cod_empresa = %s
              AND ativo = true
            ORDER BY cod_filial
        """, (cod_empresa,))
        filiais = cur.fetchall()
    finally:
        cur.close()

    cod_filial_selecionada = (request.form.get("cod_filial") or "").strip()
    base_data = (request.form.get("base_data") or "pagamento").strip()
    limpar_antes = (request.form.get("limpar_antes") or "") == "1"

    if not cod_filial_selecionada and filiais:
        cod_filial_selecionada = str(filiais[0]["cod_filial"])

    if request.method == "POST":
        try:
            arquivo = request.files.get("arquivo")

            if not arquivo or not (arquivo.filename or "").strip():
                raise ValueError("Selecione o arquivo CSV do O Closet.")

            if not cod_filial_selecionada:
                raise ValueError("Informe a filial de destino.")

            from importa_ocloset import Importa_CSV_OCloset

            resultado = Importa_CSV_OCloset(
                arquivo_csv=arquivo,
                cod_empresa_fixo=cod_empresa,
                conn=conn,
                cod_filial=int(cod_filial_selecionada),
                base_data=base_data,
                limpar_antes=limpar_antes,
            )

            registrar_historico_importacao(
                conn,
                cod_empresa,
                "CSV O Closet",
                resultado["total_importado"],
            )

            mensagem = (
                f"Importação concluída. {resultado['total_importado']} lançamento(s) importado(s), "
                f"{resultado['total_ignorado']} descartado(s), "
                f"{resultado['total_classificado']} classificado(s) automaticamente."
            )

        except Exception as e:
            conn.rollback()
            traceback.print_exc()
            erro = str(e)

    conn.close()

    return render_template(
        "importar_csv_ocloset.html",
        mensagem=mensagem,
        erro=erro,
        resultado=resultado,
        filiais=filiais,
        cod_filial_selecionada=cod_filial_selecionada,
        base_data=base_data,
        limpar_antes=limpar_antes,
        empresa_ativa=session["cod_empresa"],
        nome_empresa_ativa=session["nome_empresa"],
        url_voltar=url_for("importacoes.listar_importacoes"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------------------------------
# RECLASSIFICAR
# ---------------------------------------------------------------

@importacoes_bp.route("/importacoes/reclassificar", methods=["POST"])
def reclassificar_importacoes():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    from importa_web_postos import propagar_classificacao_detalhamento
    from services.reclassificacao_lancamentos_service import aplicar_reclassificacoes

    conn = get_connection()
    try:
        cod_empresa = str(session["cod_empresa"]).strip()
        total_classificados = classificar_lancamentos_importados(cod_empresa, conn)

        # Regras de Reclassificação de Lançamentos cadastradas depois da
        # importação passam a valer aqui. Refaz do zero (não duplica).
        reclass = aplicar_reclassificacoes(conn, cod_empresa)
        total_classificados += classificar_lancamentos_importados(cod_empresa, conn)
        propagar_classificacao_detalhamento(conn, cod_empresa)
        conn.commit()

        session["mensagem_importacoes"] = (
            f"Reclassificação concluída. {total_classificados} lançamento(s) classificado(s)"
            + (f"; {reclass['total_lancamentos']} lançamento(s) reclassificado(s) pelas "
               "regras de Reclassificação de Lançamentos." if reclass["total_lancamentos"] else ".")
        )
    except Exception as e:
        session["erro_importacoes"] = str(e)
    finally:
        conn.close()

    return redirect(url_for("importacoes.listar_importacoes"))


@importacoes_bp.route("/importacoes/classificacao-automatica", methods=["POST"])
def criar_classificacao_automatica():
    """Cria uma classificação automática a partir de um lançamento pendente da
    importação e já a aplica (o mesmo classificador da importação, para não
    existir uma segunda regra de casamento)."""
    if "cod_empresa" not in session:
        return jsonify({"ok": False, "erro": "Sessão expirada."}), 401

    cod_empresa = str(session["cod_empresa"]).strip()
    dados = request.get_json(silent=True) or {}

    texto = (dados.get("texto") or "").strip()
    complemento = (dados.get("complemento") or "").strip()

    try:
        cod_grupo = int(str(dados.get("cod_grupo") or "").strip())
        cod_conta = int(str(dados.get("cod_conta") or "").strip())
    except ValueError:
        return jsonify({"ok": False, "erro": "Informe o grupo e a conta."}), 400

    if not texto:
        return jsonify({"ok": False, "erro": "Informe o texto da classificação."}), 400

    if cod_grupo < 1 or cod_grupo > 7:
        return jsonify({"ok": False, "erro": "Grupo inválido."}), 400

    if cod_conta < 1 or cod_conta > 15:
        return jsonify({"ok": False, "erro": "Conta inválida."}), 400

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            SELECT cod_conta
            FROM contas_gerenciais
            WHERE cod_empresa = %s
              AND cod_grupo = %s
              AND cod_conta = %s
        """, (cod_empresa, cod_grupo, cod_conta))

        if cur.fetchone() is None:
            return jsonify({"ok": False, "erro": "Essa conta não existe no grupo informado."}), 400

        cur.execute("""
            SELECT id_classificacao
            FROM classificacoes_automaticas
            WHERE cod_empresa = %s
              AND LOWER(TRIM(texto)) = LOWER(TRIM(%s))
        """, (cod_empresa, texto))

        if cur.fetchone() is not None:
            return jsonify({"ok": False, "erro": "Já existe uma classificação automática com esse texto."}), 400

        cur.execute("""
            INSERT INTO classificacoes_automaticas
                (cod_empresa, texto, cod_grupo, cod_conta, complemento)
            VALUES (%s, %s, %s, %s, %s)
        """, (cod_empresa, texto, cod_grupo, cod_conta, complemento or None))

        conn.commit()
    except Exception as e:
        conn.rollback()
        cur.close()
        conn.close()
        return jsonify({"ok": False, "erro": str(e)}), 500

    cur.close()

    try:
        total = classificar_lancamentos_importados(cod_empresa, conn)

        if complemento:
            cur = conn.cursor()
            cur.execute("""
                UPDATE importacoes
                   SET complemento = %s
                 WHERE cod_empresa = %s
                   AND grupo = %s
                   AND conta = %s
                   AND COALESCE(complemento, '') = ''
                   AND LOWER(REGEXP_REPLACE(COALESCE(historico, ''), '\\s+', ' ', 'g'))
                       LIKE '%%' || LOWER(TRIM(%s)) || '%%'
            """, (complemento, cod_empresa, cod_grupo, cod_conta, texto))
            conn.commit()
            cur.close()

        session["mensagem_importacoes"] = (
            f"Classificação automática criada. {total} lançamento(s) classificado(s)."
        )
        return jsonify({"ok": True, "classificados": total})
    except Exception as e:
        conn.rollback()
        return jsonify({"ok": False, "erro": str(e)}), 500
    finally:
        conn.close()


@importacoes_bp.route("/importacoes/limpar", methods=["POST"])
def limpar_importacoes():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM importacoes
            WHERE cod_empresa = %s
        """, (session["cod_empresa"],))

        qtd = cur.rowcount

        # As duas tabelas trabalham sincronizadas: detalhamento sem a
        # sintetica correspondente nao tem como ser conferido.
        cur.execute("""
            DELETE FROM importacoes_detalhamento
            WHERE cod_empresa = %s
        """, (session["cod_empresa"],))

        qtd_detalhes = cur.rowcount
        saldos_iniciais.limpar_importados(cur, session["cod_empresa"])
        conn.commit()

        msg = f"{qtd} lançamento(s) importado(s) foram excluído(s)."

        if qtd_detalhes:
            msg += (
                f" {qtd_detalhes} linha(s) de detalhamento analítico foram "
                f"excluídas junto."
            )

        session["mensagem_importacoes"] = msg

    except Exception as e:
        conn.rollback()
        session["erro_importacoes"] = str(e)

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("importacoes.listar_importacoes"))


def iniciar_progresso():
    job_id = str(uuid.uuid4())
    IMPORT_PROGRESS[job_id] = {
        "status": "iniciando",
        "percentual": 0,
        "mensagem": "Preparando...",
        "arquivo_atual": "",
        "filial_atual": "",
        "linha_atual": 0,
        "total_linhas_arquivo": 0,
        "arquivo_index": 0,
        "total_arquivos": 0,
        "importados": 0,
        "erro": "",
    }
    return job_id


@importacoes_bp.route("/importacoes/progresso/<job_id>")
def progresso_importacao(job_id):
    return jsonify(IMPORT_PROGRESS.get(job_id, {}))


@importacoes_bp.route("/selecionar_diretorio")
def selecionar_diretorio():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    try:
        script = '''
        set chosenFolder to choose folder with prompt "Selecione o diretório dos arquivos Excel"
        POSIX path of chosenFolder
        '''

        result = subprocess.run(
            ["osascript", "-e", script],
            capture_output=True,
            text=True
        )

        if result.returncode == 0:
            diretorio = result.stdout.strip()
            if diretorio:
                session["diretorio_importacao"] = diretorio

    except Exception:
        pass

    return redirect(url_for("importacoes.importar_web_postos"))


def conflitos_transferencia(cur, cod_empresa):
    """Lançamentos já gravados para as mesmas (filial, ano, mês) que estão em importacoes.

    A tela de importação do fluxo é exclusiva do WebPostos, que traz o mês fechado da
    filial — por isso a substituição é por filial + mês/ano, e não por lançamento.
    """
    cur.execute("""
        SELECT i.cod_filial,
               MAX(i.nome_filial) AS nome_filial,
               i.ano,
               i.mes,
               (SELECT COUNT(*)
                  FROM lancamentos l
                 WHERE l.cod_empresa = i.cod_empresa
                   AND l.cod_filial = i.cod_filial
                   AND l.ano = i.ano
                   AND l.mes = i.mes) AS qtd
          FROM importacoes i
         WHERE i.cod_empresa = %s
           AND i.ano IS NOT NULL
           AND i.mes IS NOT NULL
         GROUP BY i.cod_empresa, i.cod_filial, i.ano, i.mes
         ORDER BY i.cod_filial, i.ano, i.mes
    """, (cod_empresa,))

    conflitos = []
    for cod_filial, nome_filial, ano, mes, qtd in cur.fetchall():
        if qtd and qtd > 0:
            conflitos.append({
                "cod_filial": cod_filial,
                "nome_filial": nome_filial or "",
                "ano": ano,
                "mes": mes,
                "qtd": qtd,
                "periodo": f"{str(mes).zfill(2)}/{ano}",
            })
    return conflitos


def resumo_conflitos(conflitos):
    return ", ".join(
        f"{c['nome_filial'] or c['cod_filial']} — {c['periodo']} ({c['qtd']})"
        for c in conflitos
    )


@importacoes_bp.route("/importacoes/transferir/previa")
def previa_transferencia():
    if "cod_empresa" not in session:
        return jsonify({"ok": False, "erro": "Sessão expirada."}), 401

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor()
    try:
        conflitos = conflitos_transferencia(cur, cod_empresa)
        return jsonify({
            "ok": True,
            "conflitos": conflitos,
            "total": sum(c["qtd"] for c in conflitos),
        })
    except Exception as e:
        return jsonify({"ok": False, "erro": str(e)}), 500
    finally:
        cur.close()
        conn.close()


@importacoes_bp.route("/importacoes/transferir", methods=["POST"])
def transferir_importacoes():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    confirmado = (request.form.get("confirmado") or "").strip() == "1"

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            SELECT COUNT(*)
            FROM importacoes
            WHERE cod_empresa = %s
        """, (cod_empresa,))
        total_importacoes = cur.fetchone()[0]

        if total_importacoes == 0:
            session["erro_importacoes"] = "Não existem lançamentos importados para transferir."
            return redirect(url_for("importacoes.listar_importacoes"))

        cur.execute("""
            SELECT COUNT(*)
            FROM importacoes
            WHERE cod_empresa = %s
              AND (
                    grupo IS NULL OR TRIM(CAST(grupo AS TEXT)) = ''
                 OR conta IS NULL OR TRIM(CAST(conta AS TEXT)) = ''
              )
        """, (cod_empresa,))
        pendentes = cur.fetchone()[0]

        if pendentes > 0:
            session["erro_importacoes"] = (
                f"Transferência negada. Existem {pendentes} lançamento(s) sem grupo e/ou conta."
            )
            return redirect(url_for("importacoes.listar_importacoes"))

        # A classificação feita na tela depois da importação só mexe em
        # `importacoes`: sem repassá-la aqui, o detalhe iria para
        # lancamentos_detalhamento com o grupo/conta antigos (ou vazios) e a
        # célula do matricial, que o procura por (grupo, conta), abriria vazia.
        propagar_classificacao_detalhamento(conn, cod_empresa)

        # O detalhamento analítico só vira definitivo se fechar com a conta
        # sintética. Divergência aqui é erro de leitura do PDF: transferir
        # gravaria um detalhamento que não explica o valor da célula.
        #
        # Parte de `importacoes` (o sintético) com LEFT JOIN para o detalhe,
        # não o contrário: uma conta sem NENHUMA linha de detalhamento (PDF
        # que pulou o detalhe daquela conta, ou regex que não casou nenhuma
        # linha) tem que cair aqui como soma 0 x valor da conta - partindo de
        # `importacoes_detalhamento` essa conta nunca apareceria na
        # comparação e a divergência passava batida para `lancamentos`.
        cur.execute("""
            SELECT COUNT(*)
            FROM (
                SELECT
                    i.valor AS valor_conta,
                    COALESCE(d.soma, 0) AS soma
                FROM importacoes i
                LEFT JOIN (
                    SELECT cod_filial, ano, mes, historico_conta, SUM(valor) AS soma
                    FROM importacoes_detalhamento
                    WHERE cod_empresa = %s
                    GROUP BY cod_filial, ano, mes, historico_conta
                ) d
                  ON d.cod_filial = i.cod_filial
                 AND d.ano = i.ano
                 AND d.mes = i.mes
                 AND d.historico_conta = i.historico
                WHERE i.cod_empresa = %s
            ) x
            WHERE ABS(x.soma - x.valor_conta) >= 0.01
        """, (cod_empresa, cod_empresa))
        contas_divergentes = cur.fetchone()[0]

        if contas_divergentes > 0:
            session["erro_importacoes"] = (
                f"Transferência negada. {contas_divergentes} conta(s) têm detalhamento "
                f"analítico que não fecha com o valor da conta. Reimporte o PDF analítico."
            )
            return redirect(url_for("importacoes.listar_importacoes"))

        # Lançamentos já existentes para a mesma filial/ano/mês são substituídos pela
        # importação (a tela é exclusiva do WebPostos, que traz o mês inteiro da filial).
        conflitos = conflitos_transferencia(cur, cod_empresa)

        if conflitos and not confirmado:
            session["erro_importacoes"] = (
                "Transferência não confirmada. Já existem lançamentos para: "
                + resumo_conflitos(conflitos)
                + "."
            )
            return redirect(url_for("importacoes.listar_importacoes"))

        total_substituidos = 0
        for c in conflitos:
            cur.execute("""
                DELETE FROM lancamentos
                WHERE cod_empresa = %s
                  AND cod_filial = %s
                  AND ano = %s
                  AND mes = %s
            """, (cod_empresa, c["cod_filial"], c["ano"], c["mes"]))
            total_substituidos += cur.rowcount

        cur.execute("""
            INSERT INTO lancamentos (
                cod_empresa,
                cod_filial,
                nome_filial,
                data,
                ano,
                mes,
                historico,
                valor,
                grupo,
                conta,
                descricao_conta,
                complemento
            )
            SELECT
                cod_empresa,
                cod_filial,
                nome_filial,
                data,
                ano,
                mes,
                historico,
                valor,
                grupo,
                conta,
                descricao_conta,
                complemento
            FROM importacoes
            WHERE cod_empresa = %s
        """, (cod_empresa,))

        total_transferidos = cur.rowcount

        # O detalhamento antigo sai por (filial, ano, mes) do que esta
        # chegando - NAO pela lista de conflitos, que so enxerga periodos com
        # linhas em `lancamentos`. Um periodo com detalhamento e sem
        # lancamento (apagado por fora) passaria batido e o detalhe velho
        # ficaria somando junto com o novo.
        cur.execute("""
            DELETE FROM lancamentos_detalhamento d
            WHERE d.cod_empresa = %s
              AND EXISTS (
                    SELECT 1
                    FROM importacoes_detalhamento i
                    WHERE i.cod_empresa = d.cod_empresa
                      AND i.cod_filial = d.cod_filial
                      AND i.ano = d.ano
                      AND i.mes = d.mes
              )
        """, (cod_empresa,))

        total_detalhes_substituidos = cur.rowcount

        cur.execute("""
            INSERT INTO lancamentos_detalhamento (
                cod_empresa,
                cod_filial,
                nome_filial,
                ano,
                mes,
                data,
                codigo_conta,
                historico_conta,
                descricao,
                valor,
                grupo,
                conta,
                descricao_conta,
                complemento
            )
            SELECT
                cod_empresa,
                cod_filial,
                nome_filial,
                ano,
                mes,
                data,
                codigo_conta,
                historico_conta,
                descricao,
                valor,
                grupo,
                conta,
                descricao_conta,
                complemento
            FROM importacoes_detalhamento
            WHERE cod_empresa = %s
        """, (cod_empresa,))

        total_detalhes_transferidos = cur.rowcount
        total_saldos = saldos_iniciais.transferir(cur, cod_empresa)

        cur.execute("""
            DELETE FROM importacoes
            WHERE cod_empresa = %s
        """, (cod_empresa,))

        cur.execute("""
            DELETE FROM importacoes_detalhamento
            WHERE cod_empresa = %s
        """, (cod_empresa,))

        conn.commit()

        msg = (
            f"Transferência concluída com sucesso. {total_transferidos} lançamento(s) "
            f"foram enviados para a tabela de lançamentos."
        )
        if total_detalhes_transferidos:
            msg += (
                f" {total_detalhes_transferidos} linha(s) de detalhamento "
                f"analítico acompanharam a transferência"
            )
            if total_detalhes_substituidos:
                msg += f", substituindo {total_detalhes_substituidos} anterior(es)"
            msg += "."
        if total_saldos:
            msg += f" Saldo inicial gravado para {total_saldos} filial(is)."
        if total_substituidos:
            msg += (
                f" {total_substituidos} lançamento(s) anteriores de "
                f"{resumo_conflitos(conflitos)} foram excluídos e substituídos."
            )
        session["mensagem_importacoes"] = msg

    except Exception as e:
        conn.rollback()
        session["erro_importacoes"] = str(e)

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("importacoes.listar_importacoes"))


@importacoes_bp.route("/importacoes/importar", methods=["GET", "POST"])
def importar_web_postos():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    mensagem = ""
    erro = ""
    job_id = ""

    if request.method == "POST":
        try:
            diretorio = (request.form.get("diretorio") or "").strip()
            data_lancamento = (request.form.get("data_lancamento") or "").strip()

            coluna_valor = "F"

            if not diretorio:
                raise ValueError("Informe o diretório dos arquivos.")
            if not data_lancamento:
                raise ValueError("Informe a data do lançamento.")

            resultado = Importa_Web_Postos(
                diretorio=diretorio,
                data_lancamento=data_lancamento,
                coluna_valor=coluna_valor,
                cod_empresa_fixo=session["cod_empresa"],
                callback_progresso=None
            )

            if isinstance(resultado, dict):
                total_importado = int(resultado.get("total_importado", 0))
                total_classificado = int(resultado.get("total_classificado", 0))
            else:
                total_importado = int(resultado or 0)
                total_classificado = 0

            mensagem = (
                f"Importação concluída. {total_importado} registros importados. "
                f"{total_classificado} lançamento(s) classificado(s) automaticamente."
            )
            session["diretorio_importacao"] = diretorio

        except Exception as e:
            traceback.print_exc()
            erro = str(e)

    return render_template(
        "importar_web_postos.html",
        job_id=job_id,
        mensagem=mensagem,
        erro=erro,
        diretorio_importacao=session.get("diretorio_importacao", ""),
        empresa_ativa=session["cod_empresa"],
        nome_empresa_ativa=session["nome_empresa"],
    )


@importacoes_bp.route("/importacoes/upload", methods=["GET", "POST"])
def importar_upload():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    mensagem = ""
    erro = ""

    if request.method == "POST":
        try:
            arquivos = request.files.getlist("arquivos")
            data_lancamento = (request.form.get("data_lancamento") or "").strip()

            coluna_valor = "F"

            if not arquivos:
                raise ValueError("Nenhum arquivo foi enviado.")
            if not data_lancamento:
                raise ValueError("Informe a data do lançamento.")

            resultado = Importa_Web_Postos_Arquivos(
                arquivos=arquivos,
                data_lancamento=data_lancamento,
                coluna_valor=coluna_valor,
                cod_empresa_fixo=session["cod_empresa"],
                callback_progresso=None,
            )

            if isinstance(resultado, dict):
                total_importado = int(resultado.get("total_importado", 0))
                total_classificado = int(resultado.get("total_classificado", 0))
            else:
                total_importado = int(resultado or 0)
                total_classificado = 0

            mensagem = (
                f"{total_importado} registros importados. "
                f"{total_classificado} lançamento(s) classificado(s) automaticamente."
            )

        except Exception as e:
            erro = str(e)

    return render_template(
        "importar_upload.html",
        mensagem=mensagem,
        erro=erro,
        empresa_ativa=session["cod_empresa"],
        nome_empresa_ativa=session["nome_empresa"],
    )