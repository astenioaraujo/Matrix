import os

from flask import Blueprint, render_template, session, redirect, url_for, flash, request, jsonify
from psycopg2.extras import RealDictCursor, execute_batch
from datetime import datetime, date, time, timedelta
from zoneinfo import ZoneInfo
from calendar import monthrange

from db import get_connection
from services.estoques_service import linhas_estoque
from services.estagio_descarregos_service import sincronizar_pela_compra
from services.auditoria_medicoes_service import auditar_medicoes_do_dia
from services.auditoria_descarregos_service import (
    agrupar_por_filial,
    comparar_descarregos,
    somar as somar_auditoria,
)
from services.compensacao_vendas_service import compensacoes_de_venda
from services.afericoes_ciclos_service import (
    DIAS_SEMANA_AFERICAO,
    FREQUENCIAS_AFERICAO,
    ciclo_de,
    ciclos_recentes,
    faltas_por_ciclo,
    numero_do_ciclo,
    numero_do_bico,
    numeros_dos_ciclos,
    resumo_filiais_do_ciclo,
    parametros_afericao,
    parametros_ciclo,
    pendentes_do_ciclo,
    resumo_ciclos,
    resumo_pendentes_todos,
)
from services.supabase_storage import (
    upload_arquivo as afericao_upload,
    url_publica as afericao_url,
    deletar_arquivo as afericao_deletar,
)
from services.video import preparar_video_para_upload
from services.imagem import preparar_imagem_para_upload, preparar_foto_reduzida
from services.coligadas_service import (
    coligadas_ativas,
    empresa_tem_coligadas,
    parte_do_form,
    coligada_valida,
)
from services.vendas_extras_service import (
    id_venda_extra_do_form,
    vendas_extras_sem_descarrego,
    venda_extra_travada,
)
from services.bloqueios_service import (
    DIAS_LIMITE_BLOQUEIO,
    HORAS_LIBERACAO_MEDICOES,
    data_bloqueada,
    data_limite_bloqueio,
    datas_bloqueadas,
    datas_medicao_liberadas,
    liberacoes_medicao_vigentes,
    msg_data_bloqueada,
    msg_preco_compra_travado,
    preco_compra_travado,
)
from security_helpers import (
    permissao_obrigatoria,
    usuario_tem_permissao,
    usuario_filiais_ativas,
)

operacoes_bp = Blueprint("operacoes", __name__)

def hoje_br():
    return datetime.now(ZoneInfo("America/Sao_Paulo")).date()

def parse_valor_br(valor_txt):
    valor_txt = (valor_txt or "").strip()

    if not valor_txt:
        return 0.0

    valor_txt = valor_txt.replace(".", "").replace(",", ".")

    try:
        return float(valor_txt)
    except ValueError:
        return 0.0

def aviso_filial_sem_tanque(cur, cod_empresa, cod_filial, cod_produto):
    """Mensagem de recusa quando a filial não tem tanque do produto; senão None.

    Filial sem nenhuma capacidade preenchida fica de fora: ali o cadastro não
    foi feito (toda a EMP011 está zerada) e o zero não quer dizer "sem tanque".
    Coligada não passa por aqui: não controlamos os tanques dela.
    """
    cur.execute("""
        SELECT
            COALESCE(MAX(t.capacidade_tanque), 0) AS maior_tanque,
            COALESCE(MAX(t.capacidade_tanque) FILTER (WHERE t.cod_produto = %s), 0) AS tanque_produto,
            (SELECT nome_filial FROM filiais
              WHERE cod_empresa = %s AND cod_filial = %s) AS nome_filial,
            (SELECT descricao FROM combustiveis
              WHERE cod_empresa = %s AND cod_produto = %s) AS produto
        FROM capacidade_tanques t
        WHERE t.cod_empresa = %s
          AND t.cod_filial = %s
    """, (cod_produto, cod_empresa, cod_filial, cod_empresa, cod_produto, cod_empresa, cod_filial))
    linha = cur.fetchone()

    if float(linha["maior_tanque"]) <= 0 or float(linha["tanque_produto"]) > 0:
        return None

    return (
        f"{linha['nome_filial']} não tem tanque de {linha['produto'] or cod_produto}. "
        "Descarrego não gravado: troque o produto da compra ou escolha outro destino."
    )


def recalcular_status_compra(cur, cod_empresa, id_compra):
    """O status da compra é o saldo dela: FECHADA quando tudo foi descarregado.

    Toda gravação que mexe na quantidade comprada ou nos descarregos passa por
    aqui. A exclusão de descarrego reabria a compra sem olhar o saldo — excluir
    um descarrego repetido deixava "Aberta" uma compra já toda descarregada,
    que nem aparecia mais para descarregar.
    """
    cur.execute("""
        SELECT
            CASE
                WHEN cc.quantidade_comprada - COALESCE((
                    SELECT SUM(d.quantidade_descarregada)
                    FROM descarregos_combustiveis d
                    WHERE d.cod_empresa = cc.cod_empresa
                      AND d.id_compra = cc.id_compra
                ), 0) > 0 THEN 'ABERTA'
                ELSE 'FECHADA'
            END AS status
        FROM compras_combustiveis cc
        WHERE cc.id_compra = %s
          AND cc.cod_empresa = %s
    """, (id_compra, cod_empresa))

    row = cur.fetchone()

    if not row:
        return

    cur.execute("""
        UPDATE compras_combustiveis
        SET status = %s,
            atualizado_em = NOW()
        WHERE id_compra = %s
          AND cod_empresa = %s
          AND status IS DISTINCT FROM %s
    """, (row["status"], id_compra, cod_empresa, row["status"]))

    # o descarrego anda com o estágio do carregamento na Logística
    sincronizar_pela_compra(cur, cod_empresa, id_compra, session.get("id_usuario"), session.get("nome_usuario"))

def formatar_numero_br(valor):
    try:
        return f"{float(valor):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except:
        return "0,00"
def eh_feriado_empresa(cur, cod_empresa, data_ref):
    cur.execute("""
        SELECT 1
        FROM financeiro_feriados
        WHERE cod_empresa = %s
          AND data_feriado = %s
        LIMIT 1
    """, (cod_empresa, data_ref))

    return cur.fetchone() is not None


def datas_medicao_permitidas(cur, cod_empresa, hoje=None):
    """Datas que o seletor de Informar Medições oferece.

    Hoje, mais os dias imediatamente anteriores enquanto forem domingo ou
    feriado — no primeiro dia útil a varredura para. Um feriado que ficou
    para trás de um dia útil, portanto, não aparece mais: é para esse caso
    que existe a liberação temporária (Operações → Liberar Data de
    Medição), cujas datas entram aqui enquanto estiverem vigentes.
    """
    if hoje is None:
        hoje = hoje_br()

    permitidas = [hoje]

    data_ref = hoje - timedelta(days=1)

    while True:
        eh_sabado_ou_domingo = data_ref.weekday() == 6  # apenas domingo
        eh_feriado = eh_feriado_empresa(cur, cod_empresa, data_ref)

        if eh_sabado_ou_domingo or eh_feriado:
            permitidas.append(data_ref)
            data_ref = data_ref - timedelta(days=1)
        else:
            break

    # Data futura nunca é digitável, nem liberada.
    liberadas = {d for d in datas_medicao_liberadas(cur, cod_empresa) if d <= hoje}

    return sorted(set(permitidas) | liberadas, reverse=True)


DIAS_SEMANA_OPERACOES = ["Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira",
                         "Sexta-feira", "Sábado", "Domingo"]

MESES_OPERACOES = [
    (1, "Janeiro"), (2, "Fevereiro"), (3, "Março"), (4, "Abril"),
    (5, "Maio"), (6, "Junho"), (7, "Julho"), (8, "Agosto"),
    (9, "Setembro"), (10, "Outubro"), (11, "Novembro"), (12, "Dezembro"),
]


#------------------------------------------
# MENU OPERACOES
#------------------------------------------
@operacoes_bp.route("/menu")
@permissao_obrigatoria("OPERACOES", "MENU")
def menu_operacoes():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()


    if tipo_global == "superusuario":
        permissoes = {
            "pode_menu_medicoes": True,
            "pode_informar_afericoes": True,
            "pode_consultar_afericoes": True,
            "pode_menu_afericoes": True,
            "pode_consultar_preco_compra": True,
            "pode_menu_compras": True,
            "pode_menu_descarregos": True,
            "pode_consultar_estoques": True,
            "pode_consultar_perdas_sobras": True,
            "pode_consultar_vendas": True,
            "pode_menu_emprestimos": True,
            "pode_configuracoes": True,
            "pode_bloquear_movimentacoes": True,
            "pode_menu_drenagens": True,
        }
    else:
        permissoes = {
            "pode_menu_medicoes": any(
                usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", opcao)
                for opcao in ("MENU_MEDICOES", "INFORMAR_MEDICOES", "CONSULTAR_MEDICOES")
            ),
            "pode_informar_afericoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "INFORMAR_AFERICOES"
            ),
            "pode_consultar_afericoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "CONSULTAR_AFERICOES"
            ),
            "pode_menu_afericoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "MENU_AFERICOES"
            ),
            "pode_consultar_preco_compra": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "CONSULTAR_PRECO_COMPRA"
            ),
            "pode_menu_compras": any(
                usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", opcao)
                for opcao in ("MENU_COMPRAS", "INFORMAR_PRECO_COMPRA", "INFORMAR_COMPRAS", "CONSULTAR_COMPRAS", "CONSULTAR_RESUMO_COMPRAS", "CONSULTAR_COMPRAS_TRANSITO",
                              "COMPRAS_ACOMPANHAR_CARREGAMENTOS")
            ),

            "pode_menu_descarregos": any(
                usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", opcao)
                for opcao in ("MENU_DESCARREGOS", "INFORMAR_DESCARREGOS", "CONSULTAR_DESCARREGOS", "CONSULTAR_RESUMO_DESCARREGOS")
            ),
            "pode_consultar_estoques": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "CONSULTAR_ESTOQUES"
            ),
            "pode_consultar_perdas_sobras": any(
                usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", opcao)
                for opcao in ("CONSULTAR_PERDAS_SOBRAS", "AUDITAR_DESCARREGOS", "AUDITAR_MEDICOES")
            ),
            "pode_consultar_vendas": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "CONSULTAR_VENDAS"
            ),
            "pode_menu_emprestimos": any(
                usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", opcao)
                for opcao in ("MENU_EMPRESTIMOS", "CONSULTAR_EMPRESTIMOS", "CONSULTAR_SALDO_EMPRESTIMOS")
            ),
            "pode_configuracoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "CONFIGURACOES"
            ),
            "pode_bloquear_movimentacoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "OPERACOES", "BLOQUEAR_MOVIMENTACOES"
            ),
            "pode_menu_drenagens": any(
                usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", opcao)
                for opcao in ("MENU_DRENAGENS", "INFORMAR_DRENAGENS", "CONSULTAR_DRENAGENS")
            ),
        }

    return render_template(
        "menu_operacoes.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("sistema.selecionar_sistema"),
        texto_voltar="← Voltar",
        **permissoes
    )

# ---------------------------------------
# INFORMAR MEDICOES
# ---------------------------------------
@operacoes_bp.route("/medicoes/informar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_MEDICOES",
    redirecionar_para="operacoes.menu_medicoes",
)
def informar_medicoes():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    hoje = hoje_br()

    

    data_medicao_txt = (request.values.get("data_medicao") or hoje.isoformat()).strip()

    try:
        data_medicao = date.fromisoformat(data_medicao_txt)
    except ValueError:
        data_medicao = hoje


    # BLOQUEIO REMOVIDO
    bloqueado_horario = False
    bloqueada = False

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    
    datas_permitidas = datas_medicao_permitidas(cur, cod_empresa, hoje)

    if data_medicao not in datas_permitidas:
        flash("Data de medição não permitida.", "error")
        data_medicao = hoje
        
    try:
        if tipo_global == "superusuario":
            cur.execute(
                """
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
                """,
                (cod_empresa,),
            )
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_medicoes"))

            cur.execute(
                """
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
                """,
                (cod_empresa, filiais_permitidas),
            )
            filiais = cur.fetchall() or []

        filial_sel_txt = (request.values.get("cod_filial") or "").strip()
        filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

        if filial_sel is None and len(filiais) == 1:
            filial_sel = int(filiais[0]["cod_filial"])

        codigos_filiais_permitidas = [int(f["cod_filial"]) for f in filiais]

        if filial_sel is not None and filial_sel not in codigos_filiais_permitidas and tipo_global != "superusuario":
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.informar_medicoes"))

        produtos = []
        medicoes_existentes = {}
        diferencas_existentes = {}

        cur.execute(
            """
            SELECT id_motorista, nome
            FROM logistica_motoristas
            WHERE cod_empresa = %s
              AND ativo = TRUE
            ORDER BY nome
            """,
            (cod_empresa,),
        )
        motoristas = cur.fetchall() or []

        if filial_sel is not None:
            cur.execute(
                """
                SELECT
                    c.cod_produto,
                    c.descricao,
                    COALESCE(ct.capacidade_tanque, 0) AS capacidade_tanque
                FROM combustiveis c
                JOIN capacidade_tanques ct
                  ON ct.cod_empresa = c.cod_empresa
                 AND ct.cod_filial = %s
                 AND ct.cod_produto = c.cod_produto
                WHERE c.cod_empresa = %s
                  AND COALESCE(ct.capacidade_tanque, 0) > 0
                ORDER BY c.cod_produto
                """,
                (filial_sel, cod_empresa),
            )
            produtos = cur.fetchall() or []

            cur.execute(
                """
                SELECT
                    cod_produto,
                    quantidade_medida,
                    quantidade_descarregada,
                    quantidade_vendida
                FROM medicoes
                WHERE cod_empresa = %s
                  AND cod_filial = %s
                  AND data_medicao = %s
                """,
                (cod_empresa, filial_sel, data_medicao),
            )
            rows = cur.fetchall() or []

            for r in rows:
                medicoes_existentes[str(r["cod_produto"]).strip()] = {
                    "quantidade_medida": r["quantidade_medida"],
                    "quantidade_descarregada": r["quantidade_descarregada"],
                    "quantidade_vendida": r["quantidade_vendida"],
                }

            cur.execute(
                """
                SELECT
                    d.cod_produto,
                    SUM(d.quantidade_descarregada - cc.quantidade_comprada) AS diferenca
                FROM descarregos_combustiveis d
                JOIN compras_combustiveis cc
                  ON cc.cod_empresa = d.cod_empresa
                 AND cc.id_compra = d.id_compra
                WHERE d.cod_empresa = %s
                  AND d.cod_filial_descarga = %s
                  AND d.data_descarrego = %s
                GROUP BY d.cod_produto
                """,
                (cod_empresa, filial_sel, data_medicao),
            )
            for r in cur.fetchall() or []:
                diferencas_existentes[str(r["cod_produto"]).strip()] = float(r["diferenca"] or 0)

        bloqueada = data_bloqueada(cur, cod_empresa, data_medicao)

        if request.method == "POST":
            if data_bloqueada(cur, cod_empresa, data_medicao):
                flash(msg_data_bloqueada(data_medicao), "error")
                return redirect(url_for("operacoes.informar_medicoes", data_medicao=data_medicao.isoformat()))

            try:
                cod_filial = int(request.form.get("cod_filial") or 0)
            except ValueError:
                return {"ok": False, "erro": "Filial inválida."}, 400

            if not cod_filial:
                flash("Selecione a filial.", "error")
                return redirect(url_for("operacoes.informar_medicoes"))

            if tipo_global != "superusuario" and cod_filial not in codigos_filiais_permitidas:
                flash("Filial não permitida para este usuário.", "error")
                return redirect(url_for("operacoes.informar_medicoes"))

            cur.execute(
                """
                SELECT
                    c.cod_produto,
                    COALESCE(ct.capacidade_tanque, 0) AS capacidade_tanque
                FROM combustiveis c
                JOIN capacidade_tanques ct
                  ON ct.cod_empresa = c.cod_empresa
                 AND ct.cod_filial = %s
                 AND ct.cod_produto = c.cod_produto
                WHERE c.cod_empresa = %s
                  AND COALESCE(ct.capacidade_tanque, 0) > 0
                ORDER BY c.cod_produto
                """,
                (cod_filial, cod_empresa),
            )
            produtos_salvar = cur.fetchall() or []

            for p in produtos_salvar:
                cod_produto = str(p["cod_produto"]).strip()

                valor_txt = (request.form.get(f"med_{cod_produto}") or "0").strip()
                valor_txt = valor_txt.replace(".", "").replace(",", ".")

                try:
                    quantidade = float(valor_txt) if valor_txt else 0.0
                except ValueError:
                    quantidade = 0.0

                cur.execute(
                    """
                    INSERT INTO medicoes (
                        cod_empresa,
                        cod_filial,
                        data_medicao,
                        cod_produto,
                        quantidade_medida,
                        criado_em,
                        atualizado_em
                    )
                    VALUES (%s, %s, %s, %s, %s, NOW(), NOW())
                    ON CONFLICT (cod_empresa, cod_filial, data_medicao, cod_produto)
                    DO UPDATE SET
                        quantidade_medida = EXCLUDED.quantidade_medida,
                        atualizado_em = NOW()
                    """,
                    (cod_empresa, cod_filial, data_medicao, cod_produto, quantidade),
                )

            conn.commit()
            flash("Medições salvas com sucesso.", "success")
            return redirect(url_for(
                "operacoes.informar_medicoes",
                cod_filial=cod_filial,
                data_medicao=data_medicao.isoformat()
            ))

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar medições: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return render_template(
        "informar_medicoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        hoje=hoje.strftime("%d/%m/%Y"),
        hoje_iso=hoje.isoformat(),
        data_medicao=data_medicao.strftime("%d/%m/%Y"),
        data_medicao_iso=data_medicao.isoformat(),
        datas_permitidas=datas_permitidas,
        bloqueado_horario=bloqueado_horario,
        bloqueada=bloqueada,
        msg_bloqueio=msg_data_bloqueada(data_medicao) if bloqueada else "",
        filiais=filiais,
        filial_sel=filial_sel,
        produtos=produtos,
        medicoes_existentes=medicoes_existentes,
        diferencas_existentes=diferencas_existentes,
        motoristas=motoristas,
        url_voltar=url_for("operacoes.menu_medicoes"),
        texto_voltar="← Voltar",
    )

#------------------------------------------
# AFERICOES DE BICOS
#------------------------------------------
BUCKET_AFERICOES = "afericoes"
EXTENSOES_VIDEO_AFERICAO = {".mp4", ".mov", ".m4v", ".webm", ".avi", ".mkv", ".3gp"}
EXTENSOES_IMAGEM_AFERICAO = {".jpg", ".jpeg", ".png", ".webp", ".heic", ".heif"}
LIMITE_DIFERENCA_NORMAL_ML = 100
MODOS_AFERICAO_OPCOES = [("alta", "Alta"), ("baixa", "Baixa"), ("digitado", "Digitado")]
MODOS_AFERICAO = {chave for chave, _rotulo in MODOS_AFERICAO_OPCOES}

def _tipo_arquivo_afericao(nome_arquivo):
    """'video', 'imagem' ou None (extensão não aceita)."""
    extensao = os.path.splitext(nome_arquivo)[1].lower()
    if extensao in EXTENSOES_VIDEO_AFERICAO:
        return "video"
    if extensao in EXTENSOES_IMAGEM_AFERICAO:
        return "imagem"
    return None

def _pode_afericoes(acao):
    if str(session.get("tipo_global") or "").strip().lower() == "superusuario":
        return True
    return usuario_tem_permissao(
        session.get("id_usuario"),
        str(session.get("cod_empresa") or "").strip(),
        "OPERACOES",
        acao,
    )


def _filiais_do_usuario(cur, cod_empresa, id_usuario, tipo_global):
    """Mesma regra de filiais visíveis usada em Informar/Consultar Medições."""
    if tipo_global == "superusuario":
        cur.execute(
            """
            SELECT cod_filial, nome_filial
            FROM filiais
            WHERE cod_empresa = %s
              AND ativo = TRUE
            ORDER BY cod_filial
            """,
            (cod_empresa,),
        )
        return cur.fetchall() or []

    filiais_permitidas = [int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)]

    if not filiais_permitidas:
        return []

    cur.execute(
        """
        SELECT cod_filial, nome_filial
        FROM filiais
        WHERE cod_empresa = %s
          AND ativo = TRUE
          AND cod_filial = ANY(%s)
        ORDER BY cod_filial
        """,
        (cod_empresa, filiais_permitidas),
    )
    return cur.fetchall() or []


def _apagar_arquivos_afericoes_antigas(cur, cod_empresa, cod_filial, manter_datas=2):
    """A aferição em si fica guardada pra sempre — só os vídeos/fotos das
    aferições fora das `manter_datas` datas mais recentes da filial (datas
    distintas, não quantidade de aferições) são apagados e desvinculados
    (linha de afericoes_arquivos removida); o registro continua existindo,
    só sem arquivo, pra aparecer na Consulta. Devolve os caminhos apagados,
    pra remover do Storage depois do commit."""
    cur.execute(
        """
        SELECT id_afericao
        FROM afericoes
        WHERE cod_empresa = %s
          AND cod_filial = %s
          AND data_afericao NOT IN (
              SELECT data_afericao
              FROM afericoes
              WHERE cod_empresa = %s AND cod_filial = %s
              GROUP BY data_afericao
              ORDER BY data_afericao DESC
              LIMIT %s
          )
        """,
        (cod_empresa, cod_filial, cod_empresa, cod_filial, manter_datas),
    )
    antigas = cur.fetchall() or []

    if not antigas:
        return []

    ids_antigos = [a["id_afericao"] for a in antigas]

    cur.execute(
        "SELECT arquivo FROM afericoes_arquivos WHERE id_afericao = ANY(%s)",
        (ids_antigos,),
    )
    arquivos = [a["arquivo"] for a in cur.fetchall() or []]

    cur.execute("DELETE FROM afericoes_arquivos WHERE id_afericao = ANY(%s)", (ids_antigos,))

    return arquivos


@operacoes_bp.route("/afericoes/menu")
def menu_afericoes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_informar = _pode_afericoes("INFORMAR_AFERICOES")
    pode_consultar = _pode_afericoes("CONSULTAR_AFERICOES")

    # O menu abre com a opção de menu ou com qualquer uma das de dentro.
    if not (_pode_afericoes("MENU_AFERICOES") or pode_informar or pode_consultar):
        flash("Você não tem acesso ao módulo de Aferições.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))

    return render_template(
        "menu_afericoes.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
        pode_informar=pode_informar,
        pode_consultar=pode_consultar,
        pode_parametros=_pode_afericoes("CONFIGURACOES"),
    )


# ---------------------------------------
# PARAMETROS DE AFERICAO
# ---------------------------------------
def _tela_parametros_ciclo(tipo, endpoint, titulo, evento, url_voltar):
    """Aferições e Drenagens têm a mesma tela de ciclo (dia + frequência),
    cada uma gravando na sua tabela de parâmetros."""
    tabela = {"afericao": "afericoes_parametros", "drenagem": "drenagens_parametros"}[tipo]
    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            dia_txt = (request.form.get("dia_semana") or "").strip()
            frequencia = (request.form.get("frequencia") or "").strip()
            referencia_txt = (request.form.get("data_referencia") or "").strip()

            dia_semana = int(dia_txt) if dia_txt.isdigit() else None
            referencia = None
            erro = None

            if dia_semana not in [d for d, _ in DIAS_SEMANA_AFERICAO]:
                erro = f"Dia da {evento} inválido."
            elif frequencia not in [f for f, _ in FREQUENCIAS_AFERICAO]:
                erro = "Frequência inválida."
            elif frequencia in ("DUAS_SEMANAS", "TRES_SEMANAS"):
                try:
                    referencia = date.fromisoformat(referencia_txt)
                except ValueError:
                    erro = "Informe a data de início de um ciclo."
                else:
                    if referencia.weekday() != dia_semana:
                        erro = f"A data de início do ciclo precisa cair no dia da {evento} escolhido."

            if erro:
                flash(erro, "error")
            else:
                cur.execute(
                    f"""
                    INSERT INTO {tabela} (cod_empresa, dia_semana, frequencia, data_referencia)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (cod_empresa) DO UPDATE
                    SET dia_semana = EXCLUDED.dia_semana,
                        frequencia = EXCLUDED.frequencia,
                        data_referencia = EXCLUDED.data_referencia,
                        atualizado_em = now()
                    """,
                    (cod_empresa, dia_semana, frequencia, referencia),
                )
                conn.commit()
                flash("Parâmetros salvos.", "success")

            return redirect(url_for(endpoint))

        parametros = parametros_ciclo(cur, cod_empresa, tipo)

    finally:
        cur.close()
        conn.close()

    return render_template(
        "afericoes_parametros.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        parametros=parametros,
        dias_semana=DIAS_SEMANA_AFERICAO,
        frequencias=FREQUENCIAS_AFERICAO,
        titulo=titulo,
        evento=evento,
        url_voltar=url_voltar,
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/afericoes/parametros", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_afericoes",
)
def parametros_afericoes_tela():
    return _tela_parametros_ciclo(
        "afericao", "operacoes.parametros_afericoes_tela", "Parâmetros de Aferição", "aferição",
        url_for("operacoes.menu_afericoes"),
    )


# ---------------------------------------
# INFORMAR AFERICOES
# ---------------------------------------
@operacoes_bp.route("/afericoes/informar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_AFERICOES",
    redirecionar_para="operacoes.menu_afericoes",
)
def informar_afericoes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    nome_usuario = session.get("nome_usuario", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    agora = datetime.now(ZoneInfo("America/Sao_Paulo"))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    produtos = []
    justificativas_existentes = []
    justificativas_bicos_existentes = []
    bicos_filial = []
    filiais = []
    filial_sel = None
    opcoes_ciclo = []
    ciclo_sel_inicio = None
    ciclo_sel_fim = None
    sem_parametros = False
    hoje = agora.date()

    try:
        filiais = _filiais_do_usuario(cur, cod_empresa, id_usuario, tipo_global)

        if not filiais and tipo_global != "superusuario":
            flash("Você não possui filiais habilitadas.", "error")
            return redirect(url_for("operacoes.menu_afericoes"))

        codigos_filiais_permitidas = [int(f["cod_filial"]) for f in filiais]

        filial_sel_txt = (request.values.get("cod_filial") or "").strip()
        filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

        if filial_sel is None and len(filiais) == 1:
            filial_sel = int(filiais[0]["cod_filial"])

        if filial_sel is not None and filial_sel not in codigos_filiais_permitidas and tipo_global != "superusuario":
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.informar_afericoes"))

        # Ciclo do posto (dia/frequência da empresa, Aferições → Parâmetros de
        # Aferição) — mesmo cálculo da Consulta. Sem parâmetro cadastrado, cai
        # no fluxo antigo: sem seletor de ciclo nem checkbox de "não realizada".
        parametros_do_ciclo = parametros_afericao(cur, cod_empresa)
        sem_parametros = parametros_do_ciclo is None

        if parametros_do_ciclo:
            opcoes_ciclo = [
                {"inicio": inicio, "fim": fim}
                for inicio, fim in ciclos_recentes(parametros_do_ciclo, hoje)
            ]
            numeros_ciclo = numeros_dos_ciclos(
                cur, cod_empresa, [c["inicio"] for c in opcoes_ciclo], parametros_do_ciclo, hoje,
            )
            for c in opcoes_ciclo:
                c["numero"] = numeros_ciclo.get(c["inicio"])

            ciclo_inicio_txt = (request.values.get("ciclo_inicio") or "").strip()
            candidato = None
            if ciclo_inicio_txt:
                try:
                    candidato = date.fromisoformat(ciclo_inicio_txt)
                except ValueError:
                    candidato = None

            correspondente = next((c for c in opcoes_ciclo if c["inicio"] == candidato), None)
            if correspondente:
                ciclo_sel_inicio = correspondente["inicio"]
                ciclo_sel_fim = correspondente["fim"]
            else:
                ciclo_sel_inicio, ciclo_sel_fim = ciclo_de(hoje, parametros_do_ciclo)

        if filial_sel is not None:
            cur.execute(
                """
                SELECT c.cod_produto, c.descricao
                FROM combustiveis c
                JOIN capacidade_tanques ct
                  ON ct.cod_empresa = c.cod_empresa
                 AND ct.cod_filial = %s
                 AND ct.cod_produto = c.cod_produto
                WHERE c.cod_empresa = %s
                  AND COALESCE(ct.capacidade_tanque, 0) > 0
                ORDER BY c.cod_produto
                """,
                (filial_sel, cod_empresa),
            )
            produtos = cur.fetchall() or []

        if request.method == "POST":
            try:
                cod_filial = int(request.form.get("cod_filial") or 0)
            except ValueError:
                cod_filial = 0

            if not cod_filial:
                flash("Selecione a filial.", "error")
                return redirect(url_for("operacoes.informar_afericoes"))

            if tipo_global != "superusuario" and cod_filial not in codigos_filiais_permitidas:
                flash("Filial não permitida para este usuário.", "error")
                return redirect(url_for("operacoes.informar_afericoes"))

            if (request.form.get("nao_realizada") or "").strip() == "on":
                ciclo_post_inicio_txt = (request.form.get("ciclo_inicio") or "").strip()
                ciclo_post_fim_txt = (request.form.get("ciclo_fim") or "").strip()
                justificativa = (request.form.get("justificativa") or "").strip()

                if not ciclo_post_inicio_txt or not ciclo_post_fim_txt:
                    flash("Selecione o ciclo antes de justificar.", "error")
                    return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))

                if not justificativa:
                    flash("Explique por que a aferição não foi realizada neste ciclo.", "error")
                    return redirect(url_for(
                        "operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=ciclo_post_inicio_txt,
                    ))

                try:
                    ciclo_post_inicio = date.fromisoformat(ciclo_post_inicio_txt)
                    ciclo_post_fim = date.fromisoformat(ciclo_post_fim_txt)
                except ValueError:
                    flash("Ciclo inválido.", "error")
                    return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))

                if (request.form.get("alcance_justificativa") or "").strip() == "bicos":
                    # Só alguns bicos: uma linha por bico escolhido, todos com
                    # a mesma justificativa. Só bico do cadastro da filial.
                    bicos_da_filial = _bicos_cadastro_filial(cur, cod_empresa, cod_filial)
                    escolhidos = sorted({
                        int(b) for b in request.form.getlist("bicos_justificados")
                        if b.strip().isdigit() and int(b) in bicos_da_filial
                    })
                    if not escolhidos:
                        flash("Marque os bicos que não foram aferidos.", "error")
                        return redirect(url_for(
                            "operacoes.informar_afericoes", cod_filial=cod_filial,
                            ciclo_inicio=ciclo_post_inicio_txt,
                        ))

                    for numero_bico_just in escolhidos:
                        cur.execute(
                            """
                            INSERT INTO afericoes_justificativas_bicos
                                (cod_empresa, cod_filial, ciclo_inicio, ciclo_fim, numero_bico,
                                 justificativa, id_usuario, criado_em, atualizado_em)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
                            ON CONFLICT (cod_empresa, cod_filial, ciclo_inicio, numero_bico)
                            DO UPDATE SET
                                justificativa = EXCLUDED.justificativa,
                                id_usuario = EXCLUDED.id_usuario,
                                atualizado_em = NOW()
                            """,
                            (cod_empresa, cod_filial, ciclo_post_inicio, ciclo_post_fim,
                             numero_bico_just, justificativa, id_usuario),
                        )
                    conn.commit()

                    flash(
                        "Justificativa registrada para o(s) bico(s) "
                        + ", ".join(str(b) for b in escolhidos) + ".",
                        "success",
                    )
                    return redirect(url_for(
                        "operacoes.informar_afericoes", cod_filial=cod_filial,
                        ciclo_inicio=ciclo_post_inicio_txt,
                    ))

                cur.execute(
                    """
                    INSERT INTO afericoes_justificativas
                        (cod_empresa, cod_filial, ciclo_inicio, ciclo_fim, justificativa,
                         id_usuario, criado_em, atualizado_em)
                    VALUES (%s, %s, %s, %s, %s, %s, NOW(), NOW())
                    ON CONFLICT (cod_empresa, cod_filial, ciclo_inicio)
                    DO UPDATE SET
                        justificativa = EXCLUDED.justificativa,
                        id_usuario = EXCLUDED.id_usuario,
                        atualizado_em = NOW()
                    """,
                    (cod_empresa, cod_filial, ciclo_post_inicio, ciclo_post_fim, justificativa, id_usuario),
                )
                conn.commit()

                flash("Justificativa registrada: este ciclo não ficará como pendente.", "success")
                return redirect(url_for(
                    "operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=ciclo_post_inicio_txt,
                ))

            cod_produto = (request.form.get("cod_produto") or "").strip()
            numero_bomba_txt = (request.form.get("numero_bomba") or "").strip()
            numero_bico = (request.form.get("numero_bico") or "").strip()
            modo = (request.form.get("modo") or "").strip()
            data_txt = (request.form.get("data_afericao") or "").strip()
            hora_txt = (request.form.get("hora_afericao") or "").strip()
            diferenca_txt = (request.form.get("diferenca_ml") or "0").strip()
            observacao = (request.form.get("observacao") or "").strip() or None

            if (
                not cod_produto
                or not numero_bomba_txt.isdigit()
                or not numero_bico
                or modo not in MODOS_AFERICAO
                or not data_txt
                or not hora_txt
            ):
                flash("Preencha combustível, bomba, bico, modo, data e hora da aferição.", "error")
                return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))

            numero_bomba = int(numero_bomba_txt)

            try:
                data_afericao = date.fromisoformat(data_txt)
            except ValueError:
                flash("Data da aferição inválida.", "error")
                return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))

            try:
                hora_afericao = time.fromisoformat(hora_txt)
            except ValueError:
                flash("Hora da aferição inválida.", "error")
                return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))

            diferenca_ml = parse_valor_br(diferenca_txt)

            arquivos_enviados = [a for a in request.files.getlist("arquivos") if a and a.filename]

            if not arquivos_enviados:
                flash("Envie ao menos um vídeo ou foto da aferição.", "error")
                return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))

            arquivos_classificados = []  # [(file_storage, tipo), ...]

            for a in arquivos_enviados:
                tipo = _tipo_arquivo_afericao(a.filename)
                if tipo is None:
                    flash(
                        f"Formato não suportado em '{a.filename}'. Envie vídeo "
                        "(mp4, mov, webm, avi, mkv, 3gp) ou imagem (jpg, png, webp, heic).",
                        "error",
                    )
                    return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))
                arquivos_classificados.append((a, tipo))

            try:
                uploads = []  # [(tipo, nome_no_storage, tamanho_bytes, duracao_segundos), ...]
                for a, tipo in arquivos_classificados:
                    if tipo == "video":
                        with preparar_video_para_upload(a, a.filename) as (
                            caminho, nome_arquivo, _ctype, tamanho_bytes, duracao_segundos,
                        ):
                            with open(caminho, "rb") as arquivo_para_upload:
                                nome_no_storage = afericao_upload(
                                    arquivo_para_upload, nome_arquivo, cod_empresa, bucket=BUCKET_AFERICOES
                                )
                        uploads.append((tipo, nome_no_storage, tamanho_bytes, duracao_segundos))
                    else:
                        with preparar_imagem_para_upload(a, a.filename) as (
                            caminho, nome_arquivo, _ctype, tamanho_bytes,
                        ):
                            with open(caminho, "rb") as arquivo_para_upload:
                                nome_no_storage = afericao_upload(
                                    arquivo_para_upload, nome_arquivo, cod_empresa, bucket=BUCKET_AFERICOES
                                )
                        uploads.append((tipo, nome_no_storage, tamanho_bytes, None))
            except Exception as e:
                for _t, nome_no_storage, *_ in uploads:
                    afericao_deletar(nome_no_storage, bucket=BUCKET_AFERICOES)
                flash(f"Erro ao enviar o arquivo: {e}", "error")
                return redirect(url_for("operacoes.informar_afericoes", cod_filial=cod_filial, ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None))

            cur.execute(
                """
                INSERT INTO afericoes (
                    cod_empresa,
                    cod_filial,
                    cod_produto,
                    numero_bomba,
                    numero_bico,
                    modo,
                    data_afericao,
                    hora_afericao,
                    id_usuario,
                    diferenca_ml,
                    observacao,
                    criado_em,
                    atualizado_em
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
                RETURNING id_afericao
                """,
                (
                    cod_empresa, cod_filial, cod_produto, numero_bomba, numero_bico, modo,
                    data_afericao, hora_afericao, id_usuario, diferenca_ml, observacao,
                ),
            )
            id_afericao = cur.fetchone()["id_afericao"]

            for tipo, nome_arquivo, tamanho_bytes, duracao_segundos in uploads:
                cur.execute(
                    """
                    INSERT INTO afericoes_arquivos
                        (id_afericao, tipo, arquivo, tamanho_bytes, duracao_segundos, criado_em)
                    VALUES (%s, %s, %s, %s, %s, NOW())
                    """,
                    (id_afericao, tipo, nome_arquivo, tamanho_bytes, duracao_segundos),
                )

            arquivos_para_remover = _apagar_arquivos_afericoes_antigas(cur, cod_empresa, cod_filial)

            conn.commit()

            for caminho in arquivos_para_remover:
                afericao_deletar(caminho, bucket=BUCKET_AFERICOES)

            flash(f"Aferição do bico {numero_bico} registrada com sucesso.", "success")
            return redirect(url_for(
                "operacoes.informar_afericoes",
                cod_filial=cod_filial,
                ciclo_inicio=(request.form.get("ciclo_inicio") or "").strip() or None,
            ))

        if filial_sel is not None:

            if ciclo_sel_inicio:
                # Bicos do cadastro, com o que já foi aferido/justificado no
                # ciclo escolhido — base da opção "Só alguns bicos".
                # Aferições do ciclo por número de bico (a última de cada um).
                aferidos_ciclo = {}
                cur.execute(
                    """
                    SELECT numero_bico, data_afericao, hora_afericao, diferenca_ml
                    FROM afericoes
                    WHERE cod_empresa = %s AND cod_filial = %s
                      AND data_afericao BETWEEN %s AND %s
                    ORDER BY data_afericao, hora_afericao
                    """,
                    (cod_empresa, filial_sel, ciclo_sel_inicio, ciclo_sel_fim),
                )
                for r in cur.fetchall() or []:
                    n = numero_do_bico(r["numero_bico"])
                    anterior = aferidos_ciclo.get(n)
                    aferidos_ciclo[n] = dict(r, vezes=(anterior["vezes"] + 1 if anterior else 1))
                cur.execute(
                    """
                    SELECT numero_bico, justificativa FROM afericoes_justificativas_bicos
                    WHERE cod_empresa = %s AND cod_filial = %s AND ciclo_inicio = %s
                    """,
                    (cod_empresa, filial_sel, ciclo_sel_inicio),
                )
                justificados_ciclo = {r["numero_bico"]: r["justificativa"] for r in cur.fetchall() or []}
                cur.execute(
                    """
                    SELECT bb.numero_bico, bb.numero_bomba, bb.cod_produto, c.descricao
                    FROM bombas_bicos bb
                    LEFT JOIN combustiveis c
                      ON c.cod_empresa = bb.cod_empresa AND c.cod_produto = bb.cod_produto
                    WHERE bb.cod_empresa = %s AND bb.cod_filial = %s
                    ORDER BY bb.numero_bico
                    """,
                    (cod_empresa, filial_sel),
                )
                bicos_filial = []
                for r in cur.fetchall() or []:
                    n = int(r["numero_bico"])
                    afericao = aferidos_ciclo.get(n)
                    bicos_filial.append({
                        "bico": n,
                        "bomba": r["numero_bomba"],
                        "cod_produto": r["cod_produto"],
                        "produto": r["descricao"] or r["cod_produto"] or "",
                        "aferido": afericao is not None,
                        "afericao": afericao,
                        "normal": (
                            afericao is not None
                            and abs(float(afericao["diferenca_ml"] or 0)) <= LIMITE_DIFERENCA_NORMAL_ML
                        ),
                        "justificativa": justificados_ciclo.get(n),
                    })

            if parametros_do_ciclo:
                # Mesma janela do seletor de ciclo, pra avisar que um desses
                # ciclos já tem justificativa registrada.
                cur.execute(
                    """
                    SELECT ciclo_inicio, ciclo_fim, justificativa, atualizado_em
                    FROM afericoes_justificativas
                    WHERE cod_empresa = %s AND cod_filial = %s
                    ORDER BY ciclo_inicio DESC
                    LIMIT 8
                    """,
                    (cod_empresa, filial_sel),
                )
                justificativas_existentes = cur.fetchall() or []

                cur.execute(
                    """
                    SELECT ciclo_inicio, ciclo_fim, numero_bico, justificativa, atualizado_em
                    FROM afericoes_justificativas_bicos
                    WHERE cod_empresa = %s AND cod_filial = %s
                      AND ciclo_inicio >= %s
                    ORDER BY ciclo_inicio DESC, numero_bico
                    """,
                    (cod_empresa, filial_sel, min(c["inicio"] for c in opcoes_ciclo)),
                )
                justificativas_bicos_existentes = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar a aferição: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return render_template(
        "informar_afericoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        nome_usuario=nome_usuario,
        hoje_iso=agora.date().isoformat(),
        agora_iso=agora.strftime("%H:%M"),
        filiais=filiais,
        filial_sel=filial_sel,
        produtos=produtos,
        modos_afericao=MODOS_AFERICAO_OPCOES,
        justificativas_existentes=justificativas_existentes,
        justificativas_bicos_existentes=justificativas_bicos_existentes,
        bicos_filial=bicos_filial,
        opcoes_ciclo=opcoes_ciclo,
        ciclo_sel_inicio=ciclo_sel_inicio,
        ciclo_sel_fim=ciclo_sel_fim,
        sem_parametros=sem_parametros,
        limite_diferenca=LIMITE_DIFERENCA_NORMAL_ML,
        url_voltar=url_for("operacoes.menu_afericoes"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------
# CONSULTAR AFERICOES
# ---------------------------------------
def _bicos_cadastro_filial(cur, cod_empresa, cod_filial):
    """{numero_bico: numero_bomba} do cadastro `bombas_bicos` da filial."""
    cur.execute(
        """
        SELECT numero_bico, numero_bomba FROM bombas_bicos
        WHERE cod_empresa = %s AND cod_filial = %s
        """,
        (cod_empresa, cod_filial),
    )
    return {int(r["numero_bico"]): r["numero_bomba"] for r in cur.fetchall() or []}


@operacoes_bp.route("/afericoes/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_AFERICOES",
    redirecionar_para="operacoes.menu_afericoes",
)
def consultar_afericoes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    linhas = []
    blocos = []
    filiais = []
    filial_sel = None
    ano_sel = datetime.now(ZoneInfo("America/Sao_Paulo")).year
    mes_sel = None
    ciclos = []
    ciclos_agrupados = []
    ciclo_sel_inicio = None
    ciclo_sel_fim = None
    numero_ciclo_sel = None
    pendentes_ciclo_detalhe = []
    resumo_filiais = []
    grade_bicos = []
    filial_detalhe = None
    somente_pendentes = True
    sem_parametros = False

    try:
        filiais = _filiais_do_usuario(cur, cod_empresa, id_usuario, tipo_global)
        codigos_filiais_permitidas = [int(f["cod_filial"]) for f in filiais]

        filial_sel_txt = (request.args.get("cod_filial") or "").strip()
        filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

        if filial_sel is not None and filial_sel not in codigos_filiais_permitidas and tipo_global != "superusuario":
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_afericoes"))

        if filial_sel is not None:
            filiais_consulta = [filial_sel]
        else:
            filiais_consulta = codigos_filiais_permitidas

        if not filiais_consulta:
            filiais_consulta = [-1]  # nenhuma filial permitida: consulta vazia

        # As aferições ficam guardadas pra sempre (só os arquivos antigos são
        # apagados) — mês/ano filtram o volume, igual ao Matricial (setas
        # ← → andam um mês/ano; mês vazio = todos os meses do ano escolhido).
        if "ano" in request.args:
            # Formulário foi submetido (o input de ano é sempre enviado) —
            # respeita exatamente o que o usuário pediu, inclusive mês vazio
            # (= todos os meses daquele ano).
            ano_txt = (request.args.get("ano") or "").strip()
            if ano_txt.isdigit():
                ano_sel = int(ano_txt)

            mes_txt = (request.args.get("mes") or "").strip()
            mes_sel = int(mes_txt) if mes_txt.isdigit() and 1 <= int(mes_txt) <= 12 else None
        else:
            # Primeira entrada na tela (sem filtro nenhum ainda): sugere o
            # último mês com aferição registrada, não "todos" — o histórico
            # não é mais apagado, então "todos" aqui costuma vir vazio de
            # propósito (mês sem nenhum envio) em vez de útil.
            cur.execute(
                """
                SELECT data_afericao
                FROM afericoes
                WHERE cod_empresa = %s AND cod_filial = ANY(%s)
                ORDER BY data_afericao DESC
                LIMIT 1
                """,
                (cod_empresa, filiais_consulta),
            )
            ultima = cur.fetchone()
            if ultima:
                ano_sel = ultima["data_afericao"].year
                mes_sel = ultima["data_afericao"].month

        # O controle é por ciclo (parâmetros da empresa): aferir em qualquer dia
        # do ciclo cumpre o ciclo.
        parametros_do_ciclo = parametros_afericao(cur, cod_empresa)
        sem_parametros = parametros_do_ciclo is None

        ciclo_inicio_txt = (request.args.get("ciclo_inicio") or "").strip()
        ciclo_fim_txt = (request.args.get("ciclo_fim") or "").strip()
        if ciclo_inicio_txt and ciclo_fim_txt:
            try:
                ciclo_sel_inicio = date.fromisoformat(ciclo_inicio_txt)
                ciclo_sel_fim = date.fromisoformat(ciclo_fim_txt)
            except ValueError:
                ciclo_sel_inicio = ciclo_sel_fim = None

        # Filial aberta dentro do ciclo (clique na linha do resumo por filial).
        detalhe_txt = (request.args.get("detalhe") or "").strip()
        if detalhe_txt.isdigit() and (
            int(detalhe_txt) in codigos_filiais_permitidas or tipo_global == "superusuario"
        ):
            filial_detalhe = int(detalhe_txt)

        # Checkbox "Só pendentes": vem marcado por padrão (primeira entrada
        # na tela, sem o formulário ainda submetido); uma vez submetido, só
        # fica marcado se vier no args (checkbox desmarcado não manda nada).
        if "ano" in request.args:
            somente_pendentes = "pendentes" in request.args
        else:
            somente_pendentes = True

        # Com empresa parametrizada e um mês escolhido, a primeira tela é a
        # lista de ciclos (resumo de quem aferiu/justificou/ficou pendente) —
        # só ao clicar num ciclo (ciclo_inicio/ciclo_fim na URL) é que aparece
        # a lista de aferições daquele intervalo. Sem parâmetro ou com "todos
        # os meses" (e "Só pendentes" desmarcado), cai direto na lista
        # (comportamento de antes). Com "Só pendentes" marcado, ignora
        # mês/ano e mostra os ciclos pendentes de todo o histórico.
        mostra_ciclos = bool(parametros_do_ciclo) and (bool(mes_sel) or somente_pendentes)

        if mostra_ciclos and not (ciclo_sel_inicio and ciclo_sel_fim):
            if somente_pendentes:
                hoje_consulta = datetime.now(ZoneInfo("America/Sao_Paulo")).date()
                ciclos = resumo_pendentes_todos(
                    cur, cod_empresa, filiais_consulta, parametros_do_ciclo, hoje_consulta,
                )

                # Um bloco (tabela) por mês, mais recente primeiro — os meses
                # anteriores ao atual entram com o nome em vermelho.
                meses_nomes_dict = dict(MESES_OPERACOES)
                for c in ciclos:
                    chave = (c["inicio"].year, c["inicio"].month)
                    if not ciclos_agrupados or ciclos_agrupados[-1]["chave"] != chave:
                        ciclos_agrupados.append({
                            "chave": chave,
                            "label": f"{meses_nomes_dict[chave[1]]}/{chave[0]}",
                            "atual": chave == (hoje_consulta.year, hoje_consulta.month),
                            "itens": [],
                        })
                    ciclos_agrupados[-1]["itens"].append(c)
            else:
                ciclos = resumo_ciclos(
                    cur, cod_empresa, ano_sel, mes_sel, filiais_consulta, parametros_do_ciclo,
                    datetime.now(ZoneInfo("America/Sao_Paulo")).date(),
                )
        elif ciclo_sel_inicio and ciclo_sel_fim and filial_detalhe is None:
            # Dentro do ciclo, o primeiro nível é o resumo por filial (fez ou
            # não, bicos aferidos × cadastrados, justificativa); clicar na
            # filial (detalhe=<cod_filial>) abre as aferições dela.
            resumo_filiais = resumo_filiais_do_ciclo(
                cur, cod_empresa, ciclo_sel_inicio, ciclo_sel_fim, filiais_consulta,
                LIMITE_DIFERENCA_NORMAL_ML,
            )
            if parametros_do_ciclo:
                numero_ciclo_sel = numero_do_ciclo(
                    cur, cod_empresa, ciclo_sel_inicio, parametros_do_ciclo,
                    datetime.now(ZoneInfo("America/Sao_Paulo")).date(),
                )
        else:
            if ciclo_sel_inicio and ciclo_sel_fim:
                filiais_consulta = [filial_detalhe]
                filtro_data_sql = "AND a.data_afericao BETWEEN %s AND %s"
                parametros_sql = [cod_empresa, filiais_consulta, ciclo_sel_inicio, ciclo_sel_fim]

                resumo_filiais = resumo_filiais_do_ciclo(
                    cur, cod_empresa, ciclo_sel_inicio, ciclo_sel_fim, filiais_consulta,
                    LIMITE_DIFERENCA_NORMAL_ML,
                )
                if parametros_do_ciclo:
                    numero_ciclo_sel = numero_do_ciclo(
                        cur, cod_empresa, ciclo_sel_inicio, parametros_do_ciclo,
                        datetime.now(ZoneInfo("America/Sao_Paulo")).date(),
                    )
            elif mes_sel:
                filtro_data_sql = (
                    "AND EXTRACT(YEAR FROM a.data_afericao) = %s AND EXTRACT(MONTH FROM a.data_afericao) = %s"
                )
                parametros_sql = [cod_empresa, filiais_consulta, ano_sel, mes_sel]
            else:
                filtro_data_sql = "AND EXTRACT(YEAR FROM a.data_afericao) = %s"
                parametros_sql = [cod_empresa, filiais_consulta, ano_sel]

            cur.execute(
                f"""
                SELECT
                    a.id_afericao,
                    a.cod_filial,
                    f.nome_filial,
                    a.cod_produto,
                    c.descricao AS descricao_produto,
                    a.numero_bomba,
                    a.numero_bico,
                    a.modo,
                    a.data_afericao,
                    a.hora_afericao,
                    a.diferenca_ml,
                    a.observacao,
                    u.nome AS nome_usuario
                FROM afericoes a
                LEFT JOIN filiais f
                  ON f.cod_empresa = a.cod_empresa AND f.cod_filial = a.cod_filial
                LEFT JOIN combustiveis c
                  ON c.cod_empresa = a.cod_empresa AND c.cod_produto = a.cod_produto
                LEFT JOIN usuarios u
                  ON u.id_usuario = a.id_usuario
                WHERE a.cod_empresa = %s
                  AND a.cod_filial = ANY(%s)
                  {filtro_data_sql}
                ORDER BY a.cod_filial, a.data_afericao DESC, a.hora_afericao DESC
                """,
                parametros_sql,
            )
            linhas = cur.fetchall() or []

            cur.execute(
                """
                SELECT id_afericao, tipo, arquivo, tamanho_bytes, duracao_segundos
                FROM afericoes_arquivos
                WHERE id_afericao = ANY(%s)
                ORDER BY id_arquivo
                """,
                ([l["id_afericao"] for l in linhas],),
            )
            arquivos_por_afericao = {}
            for a in cur.fetchall() or []:
                arquivos_por_afericao.setdefault(a["id_afericao"], []).append({
                    "tipo": a["tipo"],
                    "url": afericao_url(a["arquivo"], bucket=BUCKET_AFERICOES),
                    "tamanho_mb": round(a["tamanho_bytes"] / 1024 / 1024, 2) if a["tamanho_bytes"] else None,
                    "duracao_segundos": round(float(a["duracao_segundos"]), 1) if a["duracao_segundos"] else None,
                })

            for l in linhas:
                l["arquivos"] = arquivos_por_afericao.get(l["id_afericao"], [])
                l["normal"] = abs(float(l["diferenca_ml"] or 0)) <= LIMITE_DIFERENCA_NORMAL_ML

            # Ciclos marcados como "Aferição não realizada" (justificativa em
            # Informar Aferições): mesmo recorte de período, pelo início do
            # ciclo — o ciclo pertence ao mês em que começa.
            if ciclo_sel_inicio and ciclo_sel_fim:
                filtro_just_sql = "AND j.ciclo_inicio = %s"
                parametros_just = [cod_empresa, filiais_consulta, ciclo_sel_inicio]
            elif mes_sel:
                filtro_just_sql = (
                    "AND EXTRACT(YEAR FROM j.ciclo_inicio) = %s AND EXTRACT(MONTH FROM j.ciclo_inicio) = %s"
                )
                parametros_just = [cod_empresa, filiais_consulta, ano_sel, mes_sel]
            else:
                filtro_just_sql = "AND EXTRACT(YEAR FROM j.ciclo_inicio) = %s"
                parametros_just = [cod_empresa, filiais_consulta, ano_sel]

            cur.execute(
                f"""
                SELECT j.cod_filial, f.nome_filial, j.ciclo_inicio, j.ciclo_fim,
                       j.justificativa, j.atualizado_em, u.nome AS nome_usuario
                FROM afericoes_justificativas j
                LEFT JOIN filiais f
                  ON f.cod_empresa = j.cod_empresa AND f.cod_filial = j.cod_filial
                LEFT JOIN usuarios u
                  ON u.id_usuario = j.id_usuario
                WHERE j.cod_empresa = %s
                  AND j.cod_filial = ANY(%s)
                  {filtro_just_sql}
                ORDER BY j.cod_filial, j.ciclo_inicio DESC
                """,
                parametros_just,
            )
            justificativas = cur.fetchall() or []

            numeros_ciclo = {}
            if justificativas and parametros_do_ciclo:
                numeros_ciclo = numeros_dos_ciclos(
                    cur, cod_empresa, [j["ciclo_inicio"] for j in justificativas],
                    parametros_do_ciclo, datetime.now(ZoneInfo("America/Sao_Paulo")).date(),
                )

            # Um bloco por filial com as aferições e as justificativas dela —
            # a filial que só justificou (sem aferição) também aparece.
            blocos_por_filial = {}
            for l in linhas:
                b = blocos_por_filial.setdefault(l["cod_filial"], {
                    "cod_filial": l["cod_filial"], "nome_filial": l["nome_filial"],
                    "linhas": [], "justificativas": [],
                })
                b["linhas"].append(l)
            for j in justificativas:
                j["numero_ciclo"] = numeros_ciclo.get(j["ciclo_inicio"])
                b = blocos_por_filial.setdefault(j["cod_filial"], {
                    "cod_filial": j["cod_filial"], "nome_filial": j["nome_filial"],
                    "linhas": [], "justificativas": [],
                })
                b["justificativas"].append(j)
            blocos = [blocos_por_filial[k] for k in sorted(blocos_por_filial)]

            # Filial aberta dentro do ciclo: grade bico a bico (cadastro
            # bombas_bicos). Bico aferido = uma linha por aferição; bico
            # justificado = a justificativa; bico sem nada = só "faltando".
            # Aferição de bico fora do cadastro vai para o fim.
            if ciclo_sel_inicio and ciclo_sel_fim and filial_detalhe is not None:
                cur.execute(
                    """
                    SELECT bb.numero_bico, bb.numero_bomba, c.descricao
                    FROM bombas_bicos bb
                    LEFT JOIN combustiveis c
                      ON c.cod_empresa = bb.cod_empresa AND c.cod_produto = bb.cod_produto
                    WHERE bb.cod_empresa = %s AND bb.cod_filial = %s
                    ORDER BY bb.numero_bico
                    """,
                    (cod_empresa, filial_detalhe),
                )
                cadastro_bicos = cur.fetchall() or []
                cur.execute(
                    """
                    SELECT numero_bico, justificativa FROM afericoes_justificativas_bicos
                    WHERE cod_empresa = %s AND cod_filial = %s AND ciclo_inicio = %s
                    """,
                    (cod_empresa, filial_detalhe, ciclo_sel_inicio),
                )
                just_bicos = {r["numero_bico"]: r["justificativa"] for r in cur.fetchall() or []}

                afericoes_por_bico = {}
                for l in sorted(linhas, key=lambda x: (x["data_afericao"], x["hora_afericao"] or time())):
                    afericoes_por_bico.setdefault(numero_do_bico(l["numero_bico"]), []).append(l)

                numeros_cadastro = set()
                for b in cadastro_bicos:
                    n = int(b["numero_bico"])
                    numeros_cadastro.add(n)
                    lista = afericoes_por_bico.get(n, [])
                    grade_bicos.append({
                        "bico": n,
                        "bomba": b["numero_bomba"],
                        "produto": b["descricao"] or "",
                        "situacao": "AFERIDO" if lista else ("JUSTIFICADO" if n in just_bicos else "FALTANDO"),
                        "afericoes": lista,
                        "justificativa": just_bicos.get(n),
                    })
                for n, lista in sorted(afericoes_por_bico.items(), key=lambda kv: (kv[0] is None, kv[0] or 0)):
                    if n in numeros_cadastro:
                        continue
                    grade_bicos.append({
                        "bico": lista[0]["numero_bico"],
                        "bomba": lista[0]["numero_bomba"],
                        "produto": lista[0]["descricao_produto"] or lista[0]["cod_produto"],
                        # Sem cadastro de bicos na filial, não há "fora" — é aferido.
                        "situacao": "FORA_CADASTRO" if cadastro_bicos else "AFERIDO",
                        "afericoes": lista,
                        "justificativa": None,
                    })

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar aferições: {e}", "error")

    finally:
        cur.close()
        conn.close()

    # Dentro de um ciclo, "Voltar" sobe um estágio (pra lista de ciclos), não
    # pula direto pro menu — só na lista de ciclos (ou sem ciclo nenhum) é
    # que "Voltar" vai pro menu de Aferições.
    if ciclo_sel_inicio and ciclo_sel_fim and filial_detalhe is not None:
        url_voltar = url_for(
            "operacoes.consultar_afericoes", cod_filial=filial_sel, ano=ano_sel, mes=mes_sel,
            ciclo_inicio=ciclo_sel_inicio.isoformat(), ciclo_fim=ciclo_sel_fim.isoformat(),
            pendentes=1 if somente_pendentes else None,
        )
        texto_voltar = "← Voltar às filiais"
    elif ciclo_sel_inicio and ciclo_sel_fim:
        url_voltar = url_for(
            "operacoes.consultar_afericoes", cod_filial=filial_sel, ano=ano_sel, mes=mes_sel,
            pendentes=1 if somente_pendentes else None,
        )
        texto_voltar = "← Voltar aos ciclos"
    else:
        url_voltar = url_for("operacoes.menu_afericoes")
        texto_voltar = "← Voltar"

    return render_template(
        "consultar_afericoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filiais=filiais,
        filial_sel=filial_sel,
        ano=ano_sel,
        mes=mes_sel,
        linhas=linhas,
        blocos=blocos,
        ciclos=ciclos,
        ciclos_agrupados=ciclos_agrupados,
        ciclo_sel_inicio=ciclo_sel_inicio,
        ciclo_sel_fim=ciclo_sel_fim,
        numero_ciclo_sel=numero_ciclo_sel,
        pendentes_ciclo_detalhe=pendentes_ciclo_detalhe,
        resumo_filiais=resumo_filiais,
        grade_bicos=grade_bicos,
        filial_detalhe=filial_detalhe,
        somente_pendentes=somente_pendentes,
        meses_nomes=dict(MESES_OPERACOES),
        hoje=datetime.now(ZoneInfo("America/Sao_Paulo")).date(),
        sem_parametros=sem_parametros,
        limite_diferenca=LIMITE_DIFERENCA_NORMAL_ML,
        url_voltar=url_voltar,
        texto_voltar=texto_voltar,
    )


#------------------------------------------
# DRENAGEM DE TANQUES (diesel S10 / S500)
#------------------------------------------
# Transcreve a folha "Dados da drenagem do fundo de tanques de óleo diesel":
# uma drenagem = filial + data + responsável, com até 5 colunas de tanque.
# RG e assinatura não são guardados. Fotos/vídeos ficam 6 meses; a drenagem
# fica para sempre.
BUCKET_DRENAGENS = "drenagens"
MAX_TANQUES_DRENAGEM = 5
MESES_RETENCAO_ARQUIVOS_DRENAGEM = 6
ASPECTOS_DRENAGEM = ["LII", "Turvo", "Com impurezas", "Com água"]
CORES_DRENAGEM = ["Amarelado", "Incolor", "Vermelho", "Alaranjado", "Escuro"]
# Combustível de drenagem = diesel. Lido pela descrição do cadastro
# `combustiveis` (C4 "Diesel S500" e C5 "Diesel S10" na EMP010).
FILTRO_SQL_DIESEL = (
    "(c.descricao ILIKE '%%diesel%%' OR c.descricao ILIKE '%%s10%%' OR c.descricao ILIKE '%%s500%%')"
)


def _numero_ou_none(texto):
    """Número no formato brasileiro ("15.000", "0,5") ou None. Não usa
    parse_valor_br, que devolve 0 para texto inválido — "abc" viraria zero
    calado."""
    texto = (texto or "").strip().replace(" ", "")
    if not texto:
        return None
    try:
        return float(texto.replace(".", "").replace(",", "."))
    except ValueError:
        return None


def _diesel_da_filial(cur, cod_empresa, cod_filial):
    """Só o diesel que o posto tem em tanque (capacidade > 0)."""
    cur.execute(
        f"""
        SELECT c.cod_produto, c.descricao, ct.capacidade_tanque
        FROM combustiveis c
        JOIN capacidade_tanques ct
          ON ct.cod_empresa = c.cod_empresa
         AND ct.cod_filial = %s
         AND ct.cod_produto = c.cod_produto
        WHERE c.cod_empresa = %s
          AND COALESCE(ct.capacidade_tanque, 0) > 0
          AND {FILTRO_SQL_DIESEL}
        ORDER BY c.cod_produto
        """,
        (cod_filial, cod_empresa),
    )
    return cur.fetchall() or []


def _apagar_arquivos_drenagens_antigas(cur, cod_empresa):
    """Fotos/vídeos de drenagens com mais de 6 meses saem do banco (e, depois
    do commit, do Storage). A drenagem continua na Consulta, sem arquivo."""
    cur.execute(
        """
        DELETE FROM drenagens_arquivos da
        USING drenagens d
        WHERE d.id_drenagem = da.id_drenagem
          AND d.cod_empresa = %s
          AND d.data_drenagem < (CURRENT_DATE - make_interval(months => %s))
        RETURNING da.arquivo
        """,
        (cod_empresa, MESES_RETENCAO_ARQUIVOS_DRENAGEM),
    )
    return [r["arquivo"] for r in cur.fetchall() or []]


def _datas_aparelho(texto_json, quantidade):
    """lastModified (ms) que a tela manda para cada arquivo, na mesma ordem
    dos arquivos — numa foto tirada na hora é o instante da captura."""
    import json

    datas = []
    try:
        valores = json.loads(texto_json or "[]")
    except ValueError:
        valores = []
    for i in range(quantidade):
        try:
            ms = float(valores[i])
            datas.append(
                datetime.fromtimestamp(ms / 1000, ZoneInfo("America/Sao_Paulo")).replace(tzinfo=None)
            )
        except (IndexError, TypeError, ValueError, OverflowError, OSError):
            datas.append(None)
    return datas


@operacoes_bp.route("/drenagens/menu")
def menu_drenagens():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_informar = _pode_afericoes("INFORMAR_DRENAGENS")
    pode_consultar = _pode_afericoes("CONSULTAR_DRENAGENS")

    if not (_pode_afericoes("MENU_DRENAGENS") or pode_informar or pode_consultar):
        flash("Você não tem acesso ao módulo de Drenagem de Tanques.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))

    return render_template(
        "menu_drenagens.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
        pode_informar=pode_informar,
        pode_consultar=pode_consultar,        pode_parametros=_pode_afericoes("CONFIGURACOES"),
    )


#------------------------------------------
# MENU DESCARREGOS
#------------------------------------------
@operacoes_bp.route("/descarregos-combustiveis/menu")
def menu_descarregos():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_informar = _pode_afericoes("INFORMAR_DESCARREGOS")
    pode_consultar = _pode_afericoes("CONSULTAR_DESCARREGOS")
    pode_consultar_resumo = _pode_afericoes("CONSULTAR_RESUMO_DESCARREGOS")

    if not (_pode_afericoes("MENU_DESCARREGOS") or pode_informar or pode_consultar or pode_consultar_resumo):
        flash("Você não tem acesso ao módulo de Descarregos.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))

    return render_template(
        "menu_descarregos.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
        pode_informar=pode_informar,
        pode_consultar=pode_consultar,
        pode_consultar_resumo=pode_consultar_resumo,
    )


#------------------------------------------
# MENU EMPRESTIMOS
#------------------------------------------
@operacoes_bp.route("/emprestimos/menu")
def menu_emprestimos():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_consultar = _pode_afericoes("CONSULTAR_EMPRESTIMOS")
    pode_consultar_saldo = _pode_afericoes("CONSULTAR_SALDO_EMPRESTIMOS")

    if not (_pode_afericoes("MENU_EMPRESTIMOS") or pode_consultar or pode_consultar_saldo):
        flash("Você não tem acesso ao módulo de Empréstimos.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))

    return render_template(
        "menu_emprestimos.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
        pode_consultar=pode_consultar,
        pode_consultar_saldo=pode_consultar_saldo,
    )


#------------------------------------------
# MENU COMPRAS
#
# Primeiro nível com duas portas: Compras em Operações (as telas de sempre) e
# Compras em Logística (routes/compras_logistica_routes.py). Quem só pode uma
# delas entra direto nela.
#------------------------------------------
OPCOES_COMPRAS_OPERACOES = (
    "MENU_COMPRAS", "INFORMAR_PRECO_COMPRA", "INFORMAR_COMPRAS",
    "CONSULTAR_COMPRAS", "CONSULTAR_RESUMO_COMPRAS", "CONSULTAR_COMPRAS_TRANSITO",
)


def _portas_compras():
    """(pode Compras em Operações, pode Compras em Logística)"""
    return (
        any(_pode_afericoes(opcao) for opcao in OPCOES_COMPRAS_OPERACOES),
        _pode_afericoes("COMPRAS_ACOMPANHAR_CARREGAMENTOS"),
    )


def url_voltar_compras():
    """Voltar dos dois submenus: com uma porta só, o menu Compras devolveria
    para o próprio submenu, então vai direto ao menu de Operações."""
    return url_for("operacoes.menu_compras" if all(_portas_compras()) else "operacoes.menu_operacoes")


@operacoes_bp.route("/compras/menu")
def menu_compras():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_operacoes, pode_logistica = _portas_compras()
    if not (pode_operacoes or pode_logistica):
        flash("Você não tem acesso ao módulo de Compras.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))
    if not pode_logistica:
        return redirect(url_for("operacoes.menu_compras_operacoes"))
    if not pode_operacoes:
        return redirect(url_for("operacoes.menu_compras_logistica"))

    return render_template(
        "menu_compras.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
        pode_operacoes=pode_operacoes,
        pode_logistica=pode_logistica,
    )


@operacoes_bp.route("/compras-combustiveis/menu")
def menu_compras_operacoes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    if not _portas_compras()[0]:
        flash("Você não tem acesso a Compras em Operações.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))

    return render_template(
        "menu_compras_operacoes.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_voltar_compras(),
        texto_voltar="← Voltar",
        pode_informar_preco=_pode_afericoes("INFORMAR_PRECO_COMPRA"),
        pode_informar=_pode_afericoes("INFORMAR_COMPRAS"),
        pode_consultar=_pode_afericoes("CONSULTAR_COMPRAS"),
        pode_consultar_resumo=_pode_afericoes("CONSULTAR_RESUMO_COMPRAS"),
        pode_consultar_transito=_pode_afericoes("CONSULTAR_COMPRAS_TRANSITO"),
    )


#------------------------------------------
# MENU MEDICOES
#------------------------------------------
@operacoes_bp.route("/medicoes/menu")
def menu_medicoes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_informar = _pode_afericoes("INFORMAR_MEDICOES")
    pode_consultar = _pode_afericoes("CONSULTAR_MEDICOES")
    pode_perdas_sobras_motorista = _pode_afericoes("CONSULTAR_PERDAS_SOBRAS_MOTORISTA")
    pode_liberar_emprestimo = _pode_afericoes("LIBERAR_EMPRESTIMOS_MEDICAO")

    if not (
        _pode_afericoes("MENU_MEDICOES")
        or pode_informar
        or pode_consultar
        or pode_perdas_sobras_motorista
        or pode_liberar_emprestimo
    ):
        flash("Você não tem acesso ao módulo de Medições.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))

    return render_template(
        "menu_medicoes.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
        pode_informar=pode_informar,
        pode_consultar=pode_consultar,
        pode_perdas_sobras_motorista=pode_perdas_sobras_motorista,
        pode_liberar_emprestimo=pode_liberar_emprestimo,
    )


# ---------------------------------------
# LIBERAR DESCARREGO DE EMPRÉSTIMO (MEDIÇÕES)
# ---------------------------------------
# Quantidade de uma compra que ainda é da filial de origem: o comprado, menos
# o que foi liberado (empréstimos ATIVOS, cada um com a sua quantidade) e menos
# o que Operações já descarregou fora dos destinos emprestados (na própria
# origem, em coligada, em venda extra...). O descarrego de Operações feito numa
# filial de destino já está coberto pela quantidade liberada para ela — por
# isso não sai duas vezes. Usa o alias "cc" de compras_combustiveis.
SQL_LIVRE_EMPRESTIMO = """
    (cc.quantidade_comprada
     - COALESCE((SELECT SUM(e.quantidade_liberada)
                 FROM emprestimos_medicoes_descarregos e
                 WHERE e.id_compra = cc.id_compra AND e.status = 'ATIVO'), 0)
     - COALESCE((SELECT SUM(d.quantidade_descarregada)
                 FROM descarregos_combustiveis d
                 WHERE d.id_compra = cc.id_compra
                   AND NOT EXISTS (
                       SELECT 1 FROM emprestimos_medicoes_descarregos e2
                       WHERE e2.id_compra = d.id_compra
                         AND e2.status = 'ATIVO'
                         AND e2.cod_filial_destino = d.cod_filial_descarga
                   )), 0))
"""

def _litros_br(valor):
    """1234.5 -> '1.235' (litros sem casas, separador de milhar brasileiro)."""
    return f"{float(valor or 0):,.0f}".replace(",", ".")


# O que falta a filial de destino descarregar de um empréstimo: o liberado,
# menos o que Operações já descarregou nela daquela compra. Alias "emp".
SQL_SALDO_DESTINO_EMPRESTIMO = """
    (emp.quantidade_liberada
     - COALESCE((SELECT SUM(d.quantidade_descarregada)
                 FROM descarregos_combustiveis d
                 WHERE d.id_compra = emp.id_compra
                   AND d.cod_filial_descarga = emp.cod_filial_destino), 0))
"""


@operacoes_bp.route("/medicoes/emprestimos/liberar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "LIBERAR_EMPRESTIMOS_MEDICAO",
    redirecionar_para="operacoes.menu_medicoes",
)
def liberar_emprestimos_medicoes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        filiais = _filiais_do_usuario(cur, cod_empresa, id_usuario, tipo_global)
        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        if not codigos_filiais and tipo_global != "superusuario":
            flash("Você não possui filiais habilitadas.", "error")
            return redirect(url_for("operacoes.menu_medicoes"))

        if request.method == "POST":
            acao = (request.form.get("acao") or "liberar").strip()

            if acao == "cancelar":
                id_emprestimo_txt = (request.form.get("id_emprestimo") or "").strip()
                if not id_emprestimo_txt.isdigit():
                    flash("Empréstimo inválido.", "error")
                    return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

                id_emprestimo = int(id_emprestimo_txt)

                cur.execute("""
                    SELECT id_emprestimo, id_compra, cod_filial_origem, cod_filial_destino
                    FROM emprestimos_medicoes_descarregos
                    WHERE id_emprestimo = %s AND cod_empresa = %s AND status = 'ATIVO'
                    FOR UPDATE
                """, (id_emprestimo, cod_empresa))
                emprestimo = cur.fetchone()

                if not emprestimo:
                    conn.rollback()
                    flash("Empréstimo não encontrado.", "error")
                    return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

                if (tipo_global != "superusuario"
                        and int(emprestimo["cod_filial_origem"]) not in codigos_filiais
                        and int(emprestimo["cod_filial_destino"]) not in codigos_filiais):
                    conn.rollback()
                    flash("Você não tem acesso a esse empréstimo.", "error")
                    return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

                cur.execute("""
                    SELECT 1 FROM medicoes_descarregos
                    WHERE id_compra = %s AND cod_empresa = %s AND cod_filial = %s
                    LIMIT 1
                """, (emprestimo["id_compra"], cod_empresa, emprestimo["cod_filial_destino"]))

                if cur.fetchone():
                    conn.rollback()
                    flash(
                        "Já existe descarrego lançado pela filial de destino para essa "
                        "compra; exclua-o em Informar Medições antes de cancelar o empréstimo.",
                        "error",
                    )
                    return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

                cur.execute("""
                    UPDATE emprestimos_medicoes_descarregos
                    SET status = 'CANCELADO', atualizado_em = NOW()
                    WHERE id_emprestimo = %s
                """, (id_emprestimo,))
                conn.commit()
                flash("Empréstimo cancelado.", "success")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            # acao == "liberar"
            id_compra_txt = (request.form.get("id_compra") or "").strip()
            cod_filial_destino_txt = (request.form.get("cod_filial_destino") or "").strip()
            data_liberacao_txt = (request.form.get("data_liberacao") or "").strip()
            quantidade_txt = (request.form.get("quantidade_liberada") or "").strip()

            if not id_compra_txt.isdigit() or not cod_filial_destino_txt.isdigit():
                flash("Selecione a compra e a filial de destino.", "error")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            quantidade_liberada = round(parse_valor_br(quantidade_txt), 2)
            if quantidade_liberada <= 0:
                flash("Informe a quantidade a liberar (litros, maior que zero).", "error")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            id_compra = int(id_compra_txt)
            cod_filial_destino = int(cod_filial_destino_txt)

            try:
                data_liberacao = date.fromisoformat(data_liberacao_txt)
            except ValueError:
                data_liberacao = hoje_br()

            if tipo_global != "superusuario" and cod_filial_destino not in codigos_filiais:
                flash("Filial de destino não permitida para este usuário.", "error")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            cur.execute("""
                SELECT id_compra, cod_filial, cod_produto, status
                FROM compras_combustiveis
                WHERE id_compra = %s AND cod_empresa = %s
                FOR UPDATE
            """, (id_compra, cod_empresa))
            compra = cur.fetchone()

            if not compra:
                conn.rollback()
                flash("Compra não encontrada.", "error")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            cod_filial_origem = compra["cod_filial"]

            if cod_filial_origem is None:
                conn.rollback()
                flash("Essa compra não é de uma filial (é de coligada); não há empréstimo a liberar.", "error")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            cod_filial_origem = int(cod_filial_origem)

            if tipo_global != "superusuario" and cod_filial_origem not in codigos_filiais:
                flash("Você não tem acesso à filial de origem dessa compra.", "error")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            if cod_filial_origem == cod_filial_destino:
                conn.rollback()
                flash("A filial de destino tem que ser diferente da filial da compra.", "error")
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            # A compra está travada (FOR UPDATE acima): duas liberações ao
            # mesmo tempo não passam juntas do que sobra.
            cur.execute(f"""
                SELECT {SQL_LIVRE_EMPRESTIMO} AS livre
                FROM compras_combustiveis cc
                WHERE cc.id_compra = %s
            """, (id_compra,))
            livre = float(cur.fetchone()["livre"] or 0)

            if quantidade_liberada > round(livre, 2) + 0.001:
                conn.rollback()
                flash(
                    f"Só há {_litros_br(max(livre, 0))} L dessa compra ainda com a filial de "
                    f"origem; não dá para liberar {_litros_br(quantidade_liberada)} L.",
                    "error",
                )
                return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

            # Já emprestada para o mesmo destino: soma na mesma linha.
            cur.execute("""
                SELECT id_emprestimo FROM emprestimos_medicoes_descarregos
                WHERE id_compra = %s AND cod_empresa = %s
                  AND cod_filial_destino = %s AND status = 'ATIVO'
                FOR UPDATE
            """, (id_compra, cod_empresa, cod_filial_destino))
            existente = cur.fetchone()

            if existente:
                cur.execute("""
                    UPDATE emprestimos_medicoes_descarregos
                    SET quantidade_liberada = quantidade_liberada + %s,
                        data_liberacao = %s,
                        atualizado_em = NOW()
                    WHERE id_emprestimo = %s
                """, (quantidade_liberada, data_liberacao, existente["id_emprestimo"]))
                mensagem = (f"{_litros_br(quantidade_liberada)} L somados ao empréstimo "
                            "que já existia para essa filial.")
            else:
                cur.execute("""
                    INSERT INTO emprestimos_medicoes_descarregos (
                        cod_empresa, id_compra, cod_filial_origem, cod_filial_destino,
                        quantidade_liberada, data_liberacao, status, id_usuario_criador,
                        criado_em, atualizado_em
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, 'ATIVO', %s, NOW(), NOW())
                """, (cod_empresa, id_compra, cod_filial_origem, cod_filial_destino,
                      quantidade_liberada, data_liberacao, id_usuario))
                mensagem = f"Empréstimo de {_litros_br(quantidade_liberada)} L liberado."

            sobra = livre - quantidade_liberada
            if sobra > 0.001:
                mensagem += (f" Ficam {_litros_br(sobra)} L com a filial de origem, "
                             "que pode descarregar ou liberar para outra filial.")

            conn.commit()
            flash(mensagem, "success")
            return redirect(url_for("operacoes.liberar_emprestimos_medicoes"))

        # -----------------------------------
        # GET — compras disponíveis para emprestar
        # -----------------------------------
        cur.execute(f"""
            SELECT * FROM (
                SELECT
                    cc.id_compra,
                    cc.data_compra,
                    cc.cod_filial,
                    f.nome_filial,
                    cc.cod_produto,
                    c.descricao AS produto,
                    cc.quantidade_comprada,
                    {SQL_LIVRE_EMPRESTIMO} AS saldo,
                    (SELECT COALESCE(SUM(e.quantidade_liberada), 0)
                     FROM emprestimos_medicoes_descarregos e
                     WHERE e.id_compra = cc.id_compra AND e.status = 'ATIVO') AS emprestado
                FROM compras_combustiveis cc
                JOIN filiais f ON f.cod_empresa = cc.cod_empresa AND f.cod_filial = cc.cod_filial
                LEFT JOIN combustiveis c ON c.cod_empresa = cc.cod_empresa AND c.cod_produto = cc.cod_produto
                WHERE cc.cod_empresa = %s
                  AND cc.cod_filial = ANY(%s)
                  AND cc.status = 'ABERTA'
            ) x
            WHERE x.saldo > 0
            ORDER BY x.data_compra DESC, x.id_compra DESC
        """, (cod_empresa, codigos_filiais))
        compras_disponiveis = cur.fetchall() or []

        # -----------------------------------
        # GET — empréstimos ativos
        # -----------------------------------
        cur.execute(f"""
            SELECT
                emp.id_emprestimo,
                emp.id_compra,
                emp.cod_filial_origem,
                fo.nome_filial AS nome_filial_origem,
                emp.cod_filial_destino,
                fd.nome_filial AS nome_filial_destino,
                emp.data_liberacao,
                cc.cod_produto,
                c.descricao AS produto,
                cc.quantidade_comprada,
                emp.quantidade_liberada,
                {SQL_SALDO_DESTINO_EMPRESTIMO} AS saldo_destino,
                u.nome AS nome_usuario_criador,
                emp.criado_em
            FROM emprestimos_medicoes_descarregos emp
            LEFT JOIN compras_combustiveis cc
              ON cc.cod_empresa = emp.cod_empresa AND cc.id_compra = emp.id_compra
            LEFT JOIN combustiveis c
              ON c.cod_empresa = emp.cod_empresa AND c.cod_produto = cc.cod_produto
            LEFT JOIN filiais fo
              ON fo.cod_empresa = emp.cod_empresa AND fo.cod_filial = emp.cod_filial_origem
            LEFT JOIN filiais fd
              ON fd.cod_empresa = emp.cod_empresa AND fd.cod_filial = emp.cod_filial_destino
            LEFT JOIN usuarios u
              ON u.id_usuario = emp.id_usuario_criador
            WHERE emp.cod_empresa = %s
              AND emp.status = 'ATIVO'
              AND (
                    %s = 'superusuario'
                 OR emp.cod_filial_origem = ANY(%s)
                 OR emp.cod_filial_destino = ANY(%s)
              )
            ORDER BY emp.id_compra DESC, emp.criado_em
        """, (cod_empresa, tipo_global, codigos_filiais, codigos_filiais))
        emprestimos_ativos = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro: {e}", "error")
        compras_disponiveis = []
        emprestimos_ativos = []
        filiais = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "liberar_emprestimos_medicoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        hoje_iso=hoje_br().isoformat(),
        filiais=filiais,
        compras_disponiveis=compras_disponiveis,
        emprestimos_ativos=emprestimos_ativos,
        url_voltar=url_for("operacoes.menu_medicoes"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/drenagens/parametros", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_drenagens",
)
def parametros_drenagens_tela():
    return _tela_parametros_ciclo(
        "drenagem", "operacoes.parametros_drenagens_tela", "Parâmetros de Drenagem", "drenagem",
        url_for("operacoes.menu_drenagens"),
    )


@operacoes_bp.route("/drenagens/informar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_DRENAGENS",
    redirecionar_para="operacoes.menu_drenagens",
)
def informar_drenagens():
    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()
    agora = datetime.now(ZoneInfo("America/Sao_Paulo"))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    filiais = []
    filial_sel = None
    produtos = []
    drenagens_recentes = []
    ciclo_atual = None

    try:
        filiais = _filiais_do_usuario(cur, cod_empresa, id_usuario, tipo_global)

        if not filiais:
            flash("Você não possui filiais habilitadas.", "error")
            return redirect(url_for("operacoes.menu_drenagens"))

        codigos_permitidos = [int(f["cod_filial"]) for f in filiais]

        filial_txt = (request.values.get("cod_filial") or "").strip()
        filial_sel = int(filial_txt) if filial_txt.isdigit() else None
        if filial_sel is None and len(filiais) == 1:
            filial_sel = codigos_permitidos[0]

        if filial_sel is not None and filial_sel not in codigos_permitidos:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.informar_drenagens"))

        if filial_sel is not None:
            produtos = _diesel_da_filial(cur, cod_empresa, filial_sel)

        if request.method == "POST":
            # A tela envia por fetch (cabeçalho X-Drenagem-Ajax) e, na recusa,
            # fica onde está — com tudo o que foi digitado e as fotos escolhidas.
            # Recarregar a página na recusa apagava o formulário inteiro.
            ajax = request.headers.get("X-Drenagem-Ajax") == "1"
            url_tela = url_for("operacoes.informar_drenagens", cod_filial=filial_sel)

            def falhar(mensagem, coluna=None, campo=None):
                if ajax:
                    return jsonify({"ok": False, "erro": mensagem, "coluna": coluna, "campo": campo}), 400
                flash(mensagem, "error")
                return redirect(url_tela)

            if filial_sel is None:
                return falhar("Selecione o posto.")

            produtos_validos = {p["cod_produto"] for p in produtos}
            if not produtos_validos:
                return falhar("Este posto não tem tanque de diesel S10 nem S500 cadastrado.")

            responsavel = " ".join((request.form.get("responsavel") or "").split())
            try:
                data_drenagem = date.fromisoformat((request.form.get("data_drenagem") or "").strip())
                hora_drenagem = time.fromisoformat((request.form.get("hora_drenagem") or "").strip())
            except ValueError:
                return falhar("Informe a data e a hora da drenagem.")

            if not responsavel:
                return falhar("Informe o nome do responsável pela drenagem.", None, "responsavel")

            if data_drenagem > agora.date():
                return falhar("A data da drenagem não pode ser futura.")

            # Uma coluna da folha vale quando tem tanque ou produto preenchido.
            tanques = []
            nomes_vistos = set()
            for i in range(1, MAX_TANQUES_DRENAGEM + 1):
                campo = lambda nome: (request.form.get(f"{nome}_{i}") or "").strip()
                tanque = " ".join(campo("tanque").upper().split())
                cod_produto = campo("cod_produto")
                if not tanque and not cod_produto:
                    continue

                rotulo = f"Coluna {i}"
                if not tanque:
                    return falhar(f"{rotulo}: informe o tanque (ex.: TQ 3).", i, "tanque")
                if tanque in nomes_vistos:
                    return falhar(f"O tanque {tanque} aparece duas vezes na mesma drenagem.", i, "tanque")
                nomes_vistos.add(tanque)
                if cod_produto not in produtos_validos:
                    return falhar(f"{tanque}: escolha o produto (S10 ou S500).", i, "cod_produto")

                presenca_txt = campo("presenca_agua")
                if presenca_txt not in ("S", "N"):
                    return falhar(f"{tanque}: informe se há presença de água (Sim/Não).", i, "presenca_agua")

                numeros = {}
                for nome, obrigatorio, rotulo_campo in (
                    ("capacidade_litros", False, "Capacidade"),
                    ("agua_medidor_mm", True, "Presença de água no medidor (mm)"),
                    ("volume_amostra_litros", True, "Volume de amostra drenado"),
                    ("volume_agua_litros", True, "Volume de água drenado"),
                ):
                    texto = campo(nome)
                    valor = _numero_ou_none(texto)
                    if (texto and valor is None) or (obrigatorio and valor is None) or (valor is not None and valor < 0):
                        return falhar(f"{tanque}: valor inválido ou em branco em '{rotulo_campo}'.", i, nome)
                    numeros[nome] = valor

                tanques.append({
                    "tanque": tanque,
                    "cod_produto": cod_produto,
                    "aspecto": campo("aspecto")[:60] or None,
                    "cor": campo("cor")[:60] or None,
                    "presenca_agua": presenca_txt == "S",
                    "ordem": i,
                    **numeros,
                })

            if not tanques:
                return falhar("Preencha ao menos um tanque.")

            arquivos = [a for a in request.files.getlist("arquivos") if a and a.filename]
            if not arquivos:
                return falhar("Envie ao menos uma foto (ou vídeo) do volume drenado.")

            classificados = []
            for a in arquivos:
                tipo = _tipo_arquivo_afericao(a.filename)
                if tipo is None:
                    return falhar(
                        f"Formato não suportado em '{a.filename}'. Envie foto "
                        "(jpg, png, webp, heic) ou vídeo (mp4, mov, webm, 3gp)."
                    )
                classificados.append((a, tipo))

            datas_aparelho = _datas_aparelho(request.form.get("datas_arquivos"), len(classificados))
            nome_filial = next((f["nome_filial"] for f in filiais if int(f["cod_filial"]) == filial_sel), "")
            legenda = f"{filial_sel} - {nome_filial}"

            uploads = []  # (tipo, caminho_storage, tamanho, duracao, capturado_em)
            try:
                for (a, tipo), data_aparelho in zip(classificados, datas_aparelho):
                    if tipo == "video":
                        with preparar_video_para_upload(a, a.filename) as (
                            caminho, nome_arquivo, _ct, tamanho, duracao,
                        ):
                            with open(caminho, "rb") as fh:
                                nome_storage = afericao_upload(fh, nome_arquivo, cod_empresa, bucket=BUCKET_DRENAGENS)
                        uploads.append(("video", nome_storage, tamanho, duracao, data_aparelho))
                    else:
                        with preparar_foto_reduzida(a, a.filename, data_aparelho, legenda) as (
                            caminho, nome_arquivo, _ct, tamanho, capturado_em,
                        ):
                            with open(caminho, "rb") as fh:
                                nome_storage = afericao_upload(fh, nome_arquivo, cod_empresa, bucket=BUCKET_DRENAGENS)
                        uploads.append(("imagem", nome_storage, tamanho, None, capturado_em))
            except Exception as e:
                for _t, nome_storage, *_ in uploads:
                    afericao_deletar(nome_storage, bucket=BUCKET_DRENAGENS)
                return falhar(f"Erro ao enviar o arquivo: {e}")

            cur.execute(
                """
                INSERT INTO drenagens
                    (cod_empresa, cod_filial, data_drenagem, hora_drenagem, responsavel, id_usuario)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING id_drenagem
                """,
                (cod_empresa, filial_sel, data_drenagem, hora_drenagem, responsavel[:120], id_usuario),
            )
            id_drenagem = cur.fetchone()["id_drenagem"]

            execute_batch(
                cur,
                """
                INSERT INTO drenagens_tanques (
                    id_drenagem, cod_empresa, tanque, cod_produto, capacidade_litros,
                    agua_medidor_mm, aspecto, cor, volume_amostra_litros,
                    presenca_agua, volume_agua_litros, ordem
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (
                        id_drenagem, cod_empresa, t["tanque"], t["cod_produto"], t["capacidade_litros"],
                        t["agua_medidor_mm"], t["aspecto"], t["cor"], t["volume_amostra_litros"],
                        t["presenca_agua"], t["volume_agua_litros"], t["ordem"],
                    )
                    for t in tanques
                ],
            )

            execute_batch(
                cur,
                """
                INSERT INTO drenagens_arquivos
                    (id_drenagem, cod_empresa, tipo, arquivo, tamanho_bytes, duracao_segundos, capturado_em)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                [(id_drenagem, cod_empresa, *u) for u in uploads],
            )

            arquivos_para_remover = _apagar_arquivos_drenagens_antigas(cur, cod_empresa)
            conn.commit()

            for caminho in arquivos_para_remover:
                afericao_deletar(caminho, bucket=BUCKET_DRENAGENS)

            flash(f"Drenagem registrada ({len(tanques)} tanque(s), {len(uploads)} arquivo(s)).", "success")
            if ajax:
                return jsonify({"ok": True, "url": url_tela})
            return redirect(url_tela)

        if filial_sel is not None:
            cur.execute(
                """
                SELECT d.id_drenagem, d.data_drenagem, d.hora_drenagem, d.responsavel,
                       t.tanque, t.cod_produto, c.descricao AS descricao_produto,
                       t.agua_medidor_mm, t.presenca_agua, t.volume_agua_litros,
                       (SELECT count(*) FROM drenagens_arquivos a WHERE a.id_drenagem = d.id_drenagem) AS qtd_arquivos
                FROM drenagens d
                JOIN drenagens_tanques t ON t.id_drenagem = d.id_drenagem
                LEFT JOIN combustiveis c
                  ON c.cod_empresa = t.cod_empresa AND c.cod_produto = t.cod_produto
                WHERE d.cod_empresa = %s AND d.cod_filial = %s
                  AND d.id_drenagem IN (
                      SELECT id_drenagem FROM drenagens
                      WHERE cod_empresa = %s AND cod_filial = %s
                      ORDER BY data_drenagem DESC, hora_drenagem DESC
                      LIMIT 5
                  )
                ORDER BY d.data_drenagem DESC, d.hora_drenagem DESC, t.ordem
                """,
                (cod_empresa, filial_sel, cod_empresa, filial_sel),
            )
            drenagens_recentes = cur.fetchall() or []

            # Situação do posto no ciclo de hoje (Parâmetros de Drenagem).
            parametros = parametros_ciclo(cur, cod_empresa, "drenagem")
            ciclo = ciclo_de(agora.date(), parametros) if parametros else None
            if ciclo:
                cur.execute(
                    """
                    SELECT max(data_drenagem) AS ultima FROM drenagens
                    WHERE cod_empresa = %s AND cod_filial = %s
                      AND data_drenagem BETWEEN %s AND %s
                    """,
                    (cod_empresa, filial_sel, ciclo[0], ciclo[1]),
                )
                ciclo_atual = {
                    "inicio": ciclo[0],
                    "fim": ciclo[1],
                    "feita_em": (cur.fetchone() or {}).get("ultima"),
                }

    except Exception as e:
        conn.rollback()
        if request.method == "POST" and request.headers.get("X-Drenagem-Ajax") == "1":
            return jsonify({"ok": False, "erro": f"Erro ao gravar a drenagem: {e}"}), 500
        flash(f"Erro ao processar a drenagem: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return render_template(
        "informar_drenagens.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        nome_usuario=session.get("nome_usuario", ""),
        hoje_iso=agora.date().isoformat(),
        agora_iso=agora.strftime("%H:%M"),
        filiais=filiais,
        filial_sel=filial_sel,
        produtos=produtos,
        max_tanques=MAX_TANQUES_DRENAGEM,
        aspectos=ASPECTOS_DRENAGEM,
        cores=CORES_DRENAGEM,
        drenagens_recentes=drenagens_recentes,
        ciclo_atual=ciclo_atual,
        meses_retencao=MESES_RETENCAO_ARQUIVOS_DRENAGEM,
        url_voltar=url_for("operacoes.menu_drenagens"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/drenagens/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_DRENAGENS",
    redirecionar_para="operacoes.menu_drenagens",
)
def consultar_drenagens():
    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    filiais = []
    filial_sel = None
    ano_sel = hoje_br().year
    mes_sel = None
    drenagens = []
    faltas_drenagem = []
    sem_parametros = False

    try:
        filiais = _filiais_do_usuario(cur, cod_empresa, id_usuario, tipo_global)
        codigos_permitidos = [int(f["cod_filial"]) for f in filiais]

        filial_txt = (request.args.get("cod_filial") or "").strip()
        filial_sel = int(filial_txt) if filial_txt.isdigit() else None
        if filial_sel is not None and filial_sel not in codigos_permitidos:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_drenagens"))

        filiais_consulta = [filial_sel] if filial_sel is not None else (codigos_permitidos or [-1])

        # Mesma regra da Consulta de Aferições: sem filtro na URL, abre no
        # último mês com drenagem; com filtro, mês vazio = o ano inteiro.
        if "ano" in request.args:
            ano_txt = (request.args.get("ano") or "").strip()
            if ano_txt.isdigit():
                ano_sel = int(ano_txt)
            mes_txt = (request.args.get("mes") or "").strip()
            mes_sel = int(mes_txt) if mes_txt.isdigit() and 1 <= int(mes_txt) <= 12 else None
        else:
            cur.execute(
                """
                SELECT max(data_drenagem) AS ultima FROM drenagens
                WHERE cod_empresa = %s AND cod_filial = ANY(%s)
                """,
                (cod_empresa, filiais_consulta),
            )
            ultima = (cur.fetchone() or {}).get("ultima")
            if ultima:
                ano_sel, mes_sel = ultima.year, ultima.month
            else:
                mes_sel = hoje_br().month

        filtro_mes = "AND EXTRACT(MONTH FROM d.data_drenagem) = %s" if mes_sel else ""
        parametros = [cod_empresa, filiais_consulta, ano_sel] + ([mes_sel] if mes_sel else [])

        cur.execute(
            f"""
            SELECT d.id_drenagem, d.cod_filial, f.nome_filial, d.data_drenagem,
                   d.hora_drenagem, d.responsavel, u.nome AS nome_usuario
            FROM drenagens d
            LEFT JOIN filiais f ON f.cod_empresa = d.cod_empresa AND f.cod_filial = d.cod_filial
            LEFT JOIN usuarios u ON u.id_usuario = d.id_usuario
            WHERE d.cod_empresa = %s
              AND d.cod_filial = ANY(%s)
              AND EXTRACT(YEAR FROM d.data_drenagem) = %s
              {filtro_mes}
            ORDER BY d.cod_filial, d.data_drenagem DESC, d.hora_drenagem DESC
            """,
            parametros,
        )
        drenagens = cur.fetchall() or []
        ids = [d["id_drenagem"] for d in drenagens]

        cur.execute(
            """
            SELECT t.*, c.descricao AS descricao_produto
            FROM drenagens_tanques t
            LEFT JOIN combustiveis c ON c.cod_empresa = t.cod_empresa AND c.cod_produto = t.cod_produto
            WHERE t.id_drenagem = ANY(%s)
            ORDER BY t.id_drenagem, t.ordem
            """,
            (ids,),
        )
        tanques_por_drenagem = {}
        for t in cur.fetchall() or []:
            # Água achada por qualquer um dos três sinais da folha.
            t["com_agua"] = bool(
                t["presenca_agua"]
                or (t["volume_agua_litros"] or 0) > 0
                or (t["agua_medidor_mm"] or 0) > 0
            )
            tanques_por_drenagem.setdefault(t["id_drenagem"], []).append(t)

        cur.execute(
            """
            SELECT id_drenagem, tipo, arquivo, tamanho_bytes, duracao_segundos, capturado_em
            FROM drenagens_arquivos
            WHERE id_drenagem = ANY(%s)
            ORDER BY id_arquivo
            """,
            (ids,),
        )
        arquivos_por_drenagem = {}
        for a in cur.fetchall() or []:
            arquivos_por_drenagem.setdefault(a["id_drenagem"], []).append({
                "tipo": a["tipo"],
                "url": afericao_url(a["arquivo"], bucket=BUCKET_DRENAGENS),
                "tamanho_mb": round(a["tamanho_bytes"] / 1024 / 1024, 2) if a["tamanho_bytes"] else None,
                "capturado_em": a["capturado_em"],
            })

        for d in drenagens:
            d["tanques"] = tanques_por_drenagem.get(d["id_drenagem"], [])
            d["arquivos"] = arquivos_por_drenagem.get(d["id_drenagem"], [])

        # Aviso vermelho de quem não drenou, ciclo a ciclo (mesmo controle das
        # Aferições: drenar em qualquer dia do ciclo cumpre o ciclo). Só com
        # um mês escolhido, e só a partir da primeira drenagem da empresa.
        parametros = parametros_ciclo(cur, cod_empresa, "drenagem")
        sem_parametros = parametros is None
        if parametros and mes_sel:
            faltas_drenagem = faltas_por_ciclo(
                cur, cod_empresa, ano_sel, mes_sel, filiais_consulta, parametros, hoje_br(),
                tipo="drenagem",
            )

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar drenagens: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_drenagens.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        filiais=filiais,
        filial_sel=filial_sel,
        ano=ano_sel,
        mes=mes_sel,
        drenagens=drenagens,
        meses_retencao=MESES_RETENCAO_ARQUIVOS_DRENAGEM,
        faltas_drenagem=faltas_drenagem,
        sem_parametros=sem_parametros,
        url_voltar=url_for("operacoes.menu_drenagens"),
        texto_voltar="← Voltar",
    )


#------------------------------------------
# CONFIGURACOES DE OPERACOES
#------------------------------------------
@operacoes_bp.route("/configuracoes")
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def menu_configuracoes():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global == "superusuario":
        pode_capacidade_tanques = True
        pode_tanques = True
        pode_bombas_bicos = True
    else:
        # CAPACIDADE_TANQUES (antiga) segue abrindo Fornecedores e Coligadas;
        # o botão de Capacidade de Tanques tem as permissões próprias.
        pode_capacidade_tanques = usuario_tem_permissao(
            id_usuario, cod_empresa, "OPERACOES", "CAPACIDADE_TANQUES"
        )
        pode_tanques = any(
            usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", acao)
            for acao in PERMISSOES_TANQUES
        )
        pode_bombas_bicos = any(
            usuario_tem_permissao(id_usuario, cod_empresa, "OPERACOES", acao)
            for acao in ("MENU_BOMBAS_BICOS", "CADASTRAR_BOMBAS_BICOS", "CONSULTAR_BOMBAS_BICOS")
        )

    return render_template(
        "menu_configuracoes_operacoes.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
        pode_capacidade_tanques=pode_capacidade_tanques,
        pode_tanques=pode_tanques,
        pode_bombas_bicos=pode_bombas_bicos,
        pode_feriados=True,
    )

# ---------------------------------------
# CAPACIDADE DE TANQUES
# ---------------------------------------
# Submenu (25/11/2026): Cadastrar (a tela de edição) e Consultar (a mesma,
# só leitura). MENU_ abre o submenu sozinho; o menu de configurações mostra
# o botão com qualquer uma das três.

PERMISSOES_TANQUES = (
    "MENU_CAPACIDADE_TANQUES",
    "CADASTRAR_CAPACIDADE_TANQUES",
    "CONSULTAR_CAPACIDADE_TANQUES",
)


def _pode_tanques(acao):
    if str(session.get("tipo_global") or "").strip().lower() == "superusuario":
        return True
    return usuario_tem_permissao(
        session.get("id_usuario"),
        str(session.get("cod_empresa") or "").strip(),
        "OPERACOES",
        acao,
    )


@operacoes_bp.route("/configuracoes/capacidade-tanques/menu")
def menu_capacidade_tanques():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_cadastrar = _pode_tanques("CADASTRAR_CAPACIDADE_TANQUES")
    pode_consultar = _pode_tanques("CONSULTAR_CAPACIDADE_TANQUES")

    if not (_pode_tanques("MENU_CAPACIDADE_TANQUES") or pode_cadastrar or pode_consultar):
        flash("Você não tem acesso a Capacidade de Tanques.", "error")
        return redirect(url_for("operacoes.menu_configuracoes"))

    return render_template(
        "menu_capacidade_tanques.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_configuracoes"),
        texto_voltar="← Voltar",
        pode_cadastrar=pode_cadastrar,
        pode_consultar=pode_consultar,
    )


@operacoes_bp.route("/configuracoes/capacidade-tanques/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_CAPACIDADE_TANQUES",
    redirecionar_para="operacoes.menu_capacidade_tanques",
)
def consultar_capacidade_tanques():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais = _capacidade_tanques_por_filial(cur, cod_empresa)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_capacidade_tanques.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        filiais=filiais,
        url_voltar=url_for("operacoes.menu_capacidade_tanques"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/configuracoes/capacidade-tanques")
@permissao_obrigatoria(
    "OPERACOES",
    "CADASTRAR_CAPACIDADE_TANQUES",
    redirecionar_para="operacoes.menu_capacidade_tanques",
)
def capacidade_tanques():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        filiais = _capacidade_tanques_por_filial(cur, cod_empresa)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "capacidade_tanques.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filiais=filiais,
        url_voltar=url_for("operacoes.menu_capacidade_tanques"),
        texto_voltar="← Voltar",
    )


def _capacidade_tanques_por_filial(cur, cod_empresa):
    """Filiais × combustíveis com a capacidade e a composição de tanques.
    Lida pelas telas de Cadastrar e Consultar — as duas mostram o mesmo."""
    cur.execute("""
        SELECT
            f.cod_filial,
            f.nome_filial,
            c.cod_produto,
            c.descricao,
            COALESCE(ct.capacidade_tanque, 0) AS capacidade_tanque
        FROM filiais f
        CROSS JOIN combustiveis c
        LEFT JOIN capacidade_tanques ct
          ON ct.cod_empresa = f.cod_empresa
         AND ct.cod_filial = f.cod_filial
         AND ct.cod_produto = c.cod_produto
        WHERE f.cod_empresa = %s
          AND c.cod_empresa = %s
          AND f.ativo = TRUE
        ORDER BY f.cod_filial, c.cod_produto
    """, (cod_empresa, cod_empresa))

    linhas = cur.fetchall() or []

    # Composição dos tanques múltiplos (capacidade_tanques_multiplos):
    # ter linhas lá é ter vários tanques — não há flag à parte.
    cur.execute("""
        SELECT cod_filial, cod_produto, identificacao, capacidade
        FROM capacidade_tanques_multiplos
        WHERE cod_empresa = %s
        ORDER BY cod_filial, cod_produto, ordem, id_tanque_multiplo
    """, (cod_empresa,))
    multiplos = {}
    for m in cur.fetchall() or []:
        multiplos.setdefault((m["cod_filial"], m["cod_produto"]), []).append({
            "identificacao": m["identificacao"] or "",
            "capacidade": float(m["capacidade"] or 0),
        })

    for l in linhas:
        tanques = multiplos.get((l["cod_filial"], l["cod_produto"]), [])
        l["tanques"] = tanques
        soma = round(sum(t["capacidade"] for t in tanques), 2)
        l["soma_tanques"] = soma
        l["diverge"] = bool(tanques) and soma != round(float(l["capacidade_tanque"] or 0), 2)

    # AGRUPAR POR FILIAL
    filiais = {}
    for l in linhas:
        chave = l["cod_filial"]

        if chave not in filiais:
            filiais[chave] = {
                "nome_filial": l["nome_filial"],
                "itens": []
            }

        filiais[chave]["itens"].append(l)

    return filiais

# ---------------------------------------
# CONSULTAR MEDICOES
# ---------------------------------------

@operacoes_bp.route("/medicoes/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_MEDICOES",
    redirecionar_para="operacoes.menu_medicoes",
)
def consultar_medicoes():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    data_sel = (request.args.get("data") or "").strip()
    if not data_sel:
        data_sel = hoje_br().isoformat()

    filial_sel_txt = (request.args.get("cod_filial") or "").strip()
    filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_medicoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais = cur.fetchall() or []

        codigos_filiais_permitidas = [int(f["cod_filial"]) for f in filiais]

        if filial_sel is not None and tipo_global != "superusuario" and filial_sel not in codigos_filiais_permitidas:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_medicoes"))

        filtros = ["m.cod_empresa = %s"]
        params = [cod_empresa]

        if data_sel:
            filtros.append("m.data_medicao = %s")
            params.append(data_sel)

        if filial_sel is not None:
            filtros.append("m.cod_filial = %s")
            params.append(filial_sel)
        elif tipo_global != "superusuario":
            filtros.append("m.cod_filial = ANY(%s)")
            params.append(codigos_filiais_permitidas)

        where_sql = " AND ".join(filtros)

        cur.execute(f"""
            SELECT
                m.cod_filial,
                f.nome_filial,
                m.data_medicao,
                m.cod_produto,
                c.descricao,
                COALESCE(ct.capacidade_tanque, 0) AS capacidade_tanque,
                m.quantidade_medida,
                m.quantidade_descarregada,
                m.quantidade_vendida
            FROM medicoes m
            LEFT JOIN filiais f
              ON f.cod_empresa = m.cod_empresa
             AND f.cod_filial = m.cod_filial
            LEFT JOIN combustiveis c
              ON c.cod_empresa = m.cod_empresa
             AND c.cod_produto = m.cod_produto
            LEFT JOIN capacidade_tanques ct
              ON ct.cod_empresa = m.cod_empresa
             AND ct.cod_filial = m.cod_filial
             AND ct.cod_produto = m.cod_produto
            WHERE {where_sql}
              AND COALESCE(ct.capacidade_tanque, 0) > 0
            ORDER BY m.data_medicao DESC, m.cod_filial, m.cod_produto
        """, params)

        linhas = cur.fetchall() or []

        # Lançamentos do gerente em medicoes_descarregos (compra + motorista
        # + diferença), para detalhar a célula de Quantidade Descarregada —
        # mesma ideia de Informar Medições, só que aqui pode ter mais de uma
        # filial na tela. É o controle do gerente, não o descarrego real de
        # Operações (descarregos_combustiveis) — por isso tabela e filtro
        # por data_medicao direto, sem indireção de véspera.
        descarregos_detalhe = {}

        filtros_desc = ["d.cod_empresa = %s", "d.data_medicao = %s"]
        params_desc = [cod_empresa, data_sel]

        if filial_sel is not None:
            filtros_desc.append("d.cod_filial = %s")
            params_desc.append(filial_sel)
        elif tipo_global != "superusuario":
            filtros_desc.append("d.cod_filial = ANY(%s)")
            params_desc.append(codigos_filiais_permitidas)
        else:
            filtros_desc.append("d.cod_filial IS NOT NULL")

        where_desc = " AND ".join(filtros_desc)

        cur.execute(f"""
            SELECT
                d.cod_filial,
                d.cod_produto,
                d.quantidade_descarregada,
                d.quantidade_descarregada - cc.quantidade_comprada AS diferenca,
                m.nome AS nome_motorista
            FROM medicoes_descarregos d
            JOIN compras_combustiveis cc
              ON cc.cod_empresa = d.cod_empresa
             AND cc.id_compra = d.id_compra
            LEFT JOIN logistica_motoristas m
              ON m.id_motorista = d.id_motorista
            WHERE {where_desc}
            ORDER BY d.cod_filial, d.cod_produto, d.id_medicao_descarrego
        """, params_desc)

        for r in cur.fetchall() or []:
            chave = f"{r['cod_filial']}|{str(r['cod_produto']).strip()}"
            descarregos_detalhe.setdefault(chave, []).append({
                "quantidade": float(r["quantidade_descarregada"] or 0),
                "diferenca": float(r["diferenca"] or 0),
                "motorista": r["nome_motorista"] or "Sem motorista registrado",
            })

        # FILIAIS SEM MEDIÇÃO NA DATA
        # Filial sem nenhum tanque com capacidade (ex.: posto só de GNV) nunca
        # tem medição a lançar — não pode entrar no alerta.
        filtros_alerta = [
            "f.cod_empresa = %s",
            "f.ativo = TRUE",
            """EXISTS (
                SELECT 1
                FROM capacidade_tanques ct
                WHERE ct.cod_empresa = f.cod_empresa
                  AND ct.cod_filial = f.cod_filial
                  AND COALESCE(ct.capacidade_tanque, 0) > 0
            )""",
        ]
        params_where_alerta = [cod_empresa]

        if filial_sel is not None:
            filtros_alerta.append("f.cod_filial = %s")
            params_where_alerta.append(filial_sel)
        elif tipo_global != "superusuario":
            filtros_alerta.append("f.cod_filial = ANY(%s)")
            params_where_alerta.append(codigos_filiais_permitidas)

        where_alerta = " AND ".join(filtros_alerta)

        params_alerta = [data_sel] + params_where_alerta

        cur.execute(f"""
            SELECT
                f.cod_filial,
                f.nome_filial
            FROM filiais f
            LEFT JOIN medicoes m
            ON m.cod_empresa = f.cod_empresa
            AND m.cod_filial = f.cod_filial
            AND m.data_medicao = %s
            WHERE {where_alerta}
            GROUP BY f.cod_filial, f.nome_filial
            HAVING COALESCE(SUM(COALESCE(m.quantidade_medida, 0)), 0) = 0
            ORDER BY f.cod_filial
        """, params_alerta)

        filiais_sem_medicao = cur.fetchall() or []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_medicoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filiais=filiais,
        filial_sel=filial_sel,
        data_sel=data_sel,
        linhas=linhas,
        descarregos_detalhe=descarregos_detalhe,
        filiais_sem_medicao=filiais_sem_medicao,
        url_voltar=url_for("operacoes.menu_medicoes"),
        texto_voltar="← Voltar",
    )

# --------------------------------
# INFORMAR PREÇOS
# --------------------------------
@operacoes_bp.route("/precos-compra/informar")
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_PRECO_COMPRA",
    redirecionar_para="operacoes.menu_compras_operacoes",
)
def informar_preco_compra():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    data_sel = (request.args.get("data") or "").strip()
    # Logística (submenu Carregamentos) abre esta mesma tela; o Voltar leva de volta para lá
    origem = "logistica" if request.args.get("origem") == "logistica" else None

    if not data_sel:
        data_sel = hoje_br().isoformat()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT cod_produto, descricao
            FROM combustiveis
            WHERE cod_empresa = %s
            ORDER BY cod_produto
        """, (cod_empresa,))
        produtos = cur.fetchall() or []

        cur.execute("""
            SELECT cod_produto, preco_compra
            FROM precos_compra
            WHERE cod_empresa = %s
              AND data_preco = %s
        """, (cod_empresa, data_sel))
        rows = cur.fetchall() or []

        precos_existentes = {
            str(r["cod_produto"]).strip(): r["preco_compra"]
            for r in rows
        }

        historico = _historico_precos_compra(cur, cod_empresa, data_sel, produtos)

    finally:
        cur.close()
        conn.close()

    data_ref = date.fromisoformat(data_sel)
    return render_template(
        "informar_preco_compra.html",
        historico=historico,
        dias_historico=DIAS_HISTORICO_PRECO_COMPRA,
        data_anterior=(data_ref - timedelta(days=1)).isoformat(),
        data_seguinte=(data_ref + timedelta(days=1)).isoformat(),
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_sel=data_sel,
        produtos=produtos,
        precos_existentes=precos_existentes,
        travado=preco_compra_travado(data_sel),
        msg_travado=msg_preco_compra_travado(data_sel),
        url_tela=url_for("operacoes.informar_preco_compra", origem=origem),
        url_voltar=url_for("logistica.menu_carregamentos") if origem else url_for("operacoes.menu_compras_operacoes"),
        texto_voltar="← Voltar",
    )


# --------------------------------
# CONSULTAR PREÇOS DE COMPRA
# --------------------------------

DIAS_HISTORICO_PRECO_COMPRA = 92  # ~3 meses


def _historico_precos_compra(cur, cod_empresa, data_sel, produtos):
    """Grade dos preços dos ~3 meses até a data escolhida, da mais recente para
    a mais antiga: só datas com algum preço > 0 e só produtos com algum preço
    > 0 no período (zero é campo em branco, não preço). Mapa de calor de 51
    faixas por coluna, invertido como a linha de Compra da Margem Unitária:
    comprar barato é verde, caro é vermelho. Nada gravado."""
    from routes.vendas_routes import cor_excel_51

    data_ref = date.fromisoformat(data_sel)
    cur.execute("""
        SELECT data_preco, cod_produto, preco_compra
        FROM precos_compra
        WHERE cod_empresa = %s
          AND data_preco BETWEEN %s AND %s
          AND preco_compra > 0
    """, (cod_empresa, data_ref - timedelta(days=DIAS_HISTORICO_PRECO_COMPRA), data_ref))
    por_data = {}
    for r in cur.fetchall() or []:
        por_data.setdefault(r["data_preco"], {})[str(r["cod_produto"]).strip()] = float(r["preco_compra"])

    colunas = [
        {"cod": str(p["cod_produto"]).strip(), "nome": p["descricao"]}
        for p in produtos
        if any(str(p["cod_produto"]).strip() in v for v in por_data.values())
    ]
    for c in colunas:
        valores = [v[c["cod"]] for v in por_data.values() if c["cod"] in v]
        c["min"], c["max"] = min(valores), max(valores)

    linhas = []
    for d in sorted(por_data, reverse=True):
        celulas = []
        for c in colunas:
            v = por_data[d].get(c["cod"])
            celulas.append({
                "valor": v,
                # escala invertida: o preço alto vai para o vermelho
                "cor": cor_excel_51(c["min"] + c["max"] - v, c["min"], c["max"]) if v else None,
            })
        linhas.append({"data": d, "celulas": celulas})
    return {"colunas": colunas, "linhas": linhas}


@operacoes_bp.route("/precos-compra/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_PRECO_COMPRA",
    redirecionar_para="operacoes.menu_operacoes",
)
def consultar_preco_compra():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    data_ini = (request.args.get("data_ini") or "").strip()

    if not data_ini:
        data_ini = hoje_br().replace(day=1).isoformat()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT cod_produto, descricao
            FROM combustiveis
            WHERE cod_empresa = %s
            ORDER BY cod_produto
        """, (cod_empresa,))
        produtos = cur.fetchall() or []

        cur.execute("""
            SELECT
                data_preco,
                cod_produto,
                preco_compra
            FROM precos_compra
            WHERE cod_empresa = %s
              AND data_preco >= %s
            ORDER BY data_preco DESC, cod_produto
        """, (cod_empresa, data_ini))
        rows = cur.fetchall() or []

        linhas_por_data = {}
        for r in rows:
            d = r["data_preco"]
            if d not in linhas_por_data:
                linhas_por_data[d] = {}
            linhas_por_data[d][str(r["cod_produto"]).strip()] = r["preco_compra"]

        datas = sorted(linhas_por_data.keys(), reverse=True)

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_preco_compra.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_ini=data_ini,
        produtos=produtos,
        datas=datas,
        linhas_por_data=linhas_por_data,
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
    )

# ---------------------------------------
# FORNECEDORES DE COMBUSTÍVEIS
# ---------------------------------------

@operacoes_bp.route("/configuracoes/fornecedores-combustiveis", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def fornecedores_combustiveis():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            id_fornecedor = (request.form.get("id_fornecedor") or "").strip()
            nome_fornecedor = (request.form.get("nome_fornecedor") or "").strip()
            cidade_base = (request.form.get("cidade_base") or "").strip()
            ativo = True if request.form.get("ativo") == "on" else False

            if not nome_fornecedor:
                flash("Informe o nome do fornecedor.", "error")
                return redirect(url_for("operacoes.fornecedores_combustiveis"))

            if id_fornecedor:
                cur.execute("""
                    UPDATE fornecedores_combustiveis
                    SET nome_fornecedor = %s,
                        cidade_base = %s,
                        ativo = %s,
                        atualizado_em = NOW()
                    WHERE id_fornecedor = %s
                      AND cod_empresa = %s
                """, (
                    nome_fornecedor,
                    cidade_base,
                    ativo,
                    int(id_fornecedor),
                    cod_empresa
                ))
            else:
                cur.execute("""
                    INSERT INTO fornecedores_combustiveis (
                        cod_empresa,
                        nome_fornecedor,
                        cidade_base,
                        ativo,
                        criado_em,
                        atualizado_em
                    )
                    VALUES (%s, %s, %s, %s, NOW(), NOW())
                """, (
                    cod_empresa,
                    nome_fornecedor,
                    cidade_base,
                    ativo
                ))

            conn.commit()
            flash("Fornecedor salvo com sucesso.", "success")
            return redirect(url_for("operacoes.fornecedores_combustiveis"))

        cur.execute("""
            SELECT
                id_fornecedor,
                nome_fornecedor,
                cidade_base,
                ativo
            FROM fornecedores_combustiveis
            WHERE cod_empresa = %s
            ORDER BY nome_fornecedor
        """, (cod_empresa,))

        fornecedores = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar fornecedores: {e}", "error")
        fornecedores = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "fornecedores_combustiveis.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        fornecedores=fornecedores,
        url_voltar=url_for("operacoes.menu_configuracoes"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/configuracoes/fornecedores-combustiveis/excluir/<int:id_fornecedor>", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def excluir_fornecedor_combustivel(id_fornecedor):
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM fornecedores_combustiveis
            WHERE id_fornecedor = %s
              AND cod_empresa = %s
        """, (id_fornecedor, cod_empresa))

        conn.commit()
        flash("Fornecedor excluído com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Não foi possível excluir. Use inativar se ele já estiver vinculado a compras. Erro: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("operacoes.fornecedores_combustiveis"))

# ---------------------------------------
# COLIGADAS
# ---------------------------------------

@operacoes_bp.route("/configuracoes/coligadas", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def coligadas_operacoes():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            id_coligada = (request.form.get("id_coligada") or "").strip()
            nome = (request.form.get("nome") or "").strip()
            nome_fantasia = (request.form.get("nome_fantasia") or "").strip()
            cnpj = (request.form.get("cnpj") or "").strip()
            ordem_txt = (request.form.get("ordem") or "10").strip()
            ordem = int(ordem_txt) if ordem_txt.isdigit() else 10
            ativo = True if request.form.get("ativo") == "on" else False

            if not nome:
                flash("Informe o nome da coligada.", "error")
                return redirect(url_for("operacoes.coligadas_operacoes"))

            if id_coligada.isdigit():
                cur.execute("""
                    UPDATE operacoes_coligadas
                    SET nome = %s,
                        nome_fantasia = %s,
                        cnpj = %s,
                        ordem = %s,
                        ativo = %s,
                        atualizado_em = NOW()
                    WHERE id_coligada = %s
                      AND cod_empresa = %s
                """, (nome, nome_fantasia or None, cnpj or None, ordem, ativo,
                      int(id_coligada), cod_empresa))
            else:
                cur.execute("""
                    INSERT INTO operacoes_coligadas (
                        cod_empresa, nome, nome_fantasia, cnpj, ordem, ativo,
                        criado_em, atualizado_em
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, NOW(), NOW())
                """, (cod_empresa, nome, nome_fantasia or None, cnpj or None, ordem, ativo))

            conn.commit()
            flash("Coligada salva com sucesso.", "success")
            return redirect(url_for("operacoes.coligadas_operacoes"))

        cur.execute("""
            SELECT id_coligada, nome, nome_fantasia, cnpj, ordem, ativo
            FROM operacoes_coligadas
            WHERE cod_empresa = %s
            ORDER BY ordem, nome
        """, (cod_empresa,))
        coligadas = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar coligadas: {e}", "error")
        coligadas = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "coligadas_operacoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        coligadas=coligadas,
        url_voltar=url_for("operacoes.menu_configuracoes"),
        texto_voltar="\u2190 Voltar",
    )


@operacoes_bp.route("/configuracoes/coligadas/excluir/<int:id_coligada>", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def excluir_coligada_operacoes(id_coligada):
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM operacoes_coligadas
            WHERE id_coligada = %s
              AND cod_empresa = %s
        """, (id_coligada, cod_empresa))

        conn.commit()
        flash("Coligada excluída com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(
            "Não foi possível excluir: a coligada já tem compras ou descarregos. "
            f"Desmarque \"Ativo\" para tirá-la das telas sem apagar o histórico. Erro: {e}",
            "error",
        )

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("operacoes.coligadas_operacoes"))


# ---------------------------------------
# BOMBAS E BICOS
# ---------------------------------------

def _pode_bombas_bicos(acao):
    if str(session.get("tipo_global") or "").strip().lower() == "superusuario":
        return True
    return usuario_tem_permissao(
        session.get("id_usuario"),
        str(session.get("cod_empresa") or "").strip(),
        "OPERACOES",
        acao,
    )


@operacoes_bp.route("/configuracoes/bombas-bicos/menu")
def menu_bombas_bicos():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_cadastrar = _pode_bombas_bicos("CADASTRAR_BOMBAS_BICOS")
    pode_consultar = _pode_bombas_bicos("CONSULTAR_BOMBAS_BICOS")

    # O menu abre com a opção de menu ou com qualquer uma das de dentro.
    if not (_pode_bombas_bicos("MENU_BOMBAS_BICOS") or pode_cadastrar or pode_consultar):
        flash("Você não tem acesso a Bombas e Bicos.", "error")
        return redirect(url_for("operacoes.menu_configuracoes"))

    return render_template(
        "menu_bombas_bicos.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_configuracoes"),
        texto_voltar="← Voltar",
        pode_cadastrar=pode_cadastrar,
        pode_consultar=pode_consultar,
    )


def _bombas_bicos_por_filial(cur, cod_empresa):
    cur.execute("""
        SELECT
            f.cod_filial,
            f.nome_filial,
            bb.id_bomba_bico,
            bb.numero_bomba,
            bb.numero_bico,
            bb.cod_produto,
            bb.observacao,
            c.descricao
        FROM filiais f
        LEFT JOIN bombas_bicos bb
          ON bb.cod_empresa = f.cod_empresa
         AND bb.cod_filial = f.cod_filial
        LEFT JOIN combustiveis c
          ON c.cod_empresa = f.cod_empresa
         AND c.cod_produto = bb.cod_produto
        WHERE f.cod_empresa = %s
          AND f.ativo = TRUE
        ORDER BY f.cod_filial, bb.numero_bomba, bb.numero_bico
    """, (cod_empresa,))

    linhas = cur.fetchall() or []

    filiais = {}
    for l in linhas:
        chave = l["cod_filial"]

        if chave not in filiais:
            filiais[chave] = {
                "nome_filial": l["nome_filial"],
                "itens": []
            }

        if l["id_bomba_bico"] is not None:
            filiais[chave]["itens"].append(l)

    return filiais


@operacoes_bp.route("/configuracoes/bombas-bicos/cadastrar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CADASTRAR_BOMBAS_BICOS",
    redirecionar_para="operacoes.menu_bombas_bicos",
)
def cadastrar_bombas_bicos():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            id_bomba_bico = (request.form.get("id_bomba_bico") or "").strip()
            cod_filial_txt = (request.form.get("cod_filial") or "").strip()
            numero_bomba_txt = (request.form.get("numero_bomba") or "").strip()
            numero_bico_txt = (request.form.get("numero_bico") or "").strip()
            cod_produto = (request.form.get("cod_produto") or "").strip()
            observacao = (request.form.get("observacao") or "").strip() or None

            if not (cod_filial_txt.isdigit() and numero_bomba_txt.isdigit()
                    and numero_bico_txt.isdigit() and cod_produto):
                flash("Preencha filial, bomba, bico e combustível.", "error")
                return redirect(url_for("operacoes.cadastrar_bombas_bicos"))

            cod_filial = int(cod_filial_txt)
            numero_bomba = int(numero_bomba_txt)
            numero_bico = int(numero_bico_txt)

            if id_bomba_bico:
                cur.execute("""
                    UPDATE bombas_bicos
                    SET cod_filial = %s,
                        numero_bomba = %s,
                        numero_bico = %s,
                        cod_produto = %s,
                        observacao = %s,
                        atualizado_em = NOW()
                    WHERE id_bomba_bico = %s
                      AND cod_empresa = %s
                """, (
                    cod_filial, numero_bomba, numero_bico, cod_produto, observacao,
                    int(id_bomba_bico), cod_empresa
                ))
            else:
                cur.execute("""
                    INSERT INTO bombas_bicos (
                        cod_empresa, cod_filial, numero_bomba, numero_bico,
                        cod_produto, observacao, criado_em, atualizado_em
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, NOW(), NOW())
                    ON CONFLICT (cod_empresa, cod_filial, numero_bomba, numero_bico)
                    DO UPDATE SET
                        cod_produto = EXCLUDED.cod_produto,
                        observacao = EXCLUDED.observacao,
                        atualizado_em = NOW()
                """, (cod_empresa, cod_filial, numero_bomba, numero_bico, cod_produto, observacao))

            conn.commit()
            flash("Bico salvo com sucesso.", "success")
            return redirect(url_for("operacoes.cadastrar_bombas_bicos"))

        filiais = _bombas_bicos_por_filial(cur, cod_empresa)

        cur.execute("""
            SELECT cod_produto, descricao
            FROM combustiveis
            WHERE cod_empresa = %s
            ORDER BY cod_produto
        """, (cod_empresa,))

        combustiveis = cur.fetchall() or []

        # Sugestões de observação: o que já foi digitado antes, nunca texto
        # pré-pronto — com a base zerada, a lista vem vazia mesmo.
        cur.execute("""
            SELECT DISTINCT observacao
            FROM bombas_bicos
            WHERE cod_empresa = %s
              AND observacao IS NOT NULL
              AND observacao <> ''
            ORDER BY observacao
        """, (cod_empresa,))

        observacoes_sugeridas = [r["observacao"] for r in (cur.fetchall() or [])]

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar bombas e bicos: {e}", "error")
        filiais = {}
        combustiveis = []
        observacoes_sugeridas = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "bombas_bicos.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filiais=filiais,
        combustiveis=combustiveis,
        observacoes_sugeridas=observacoes_sugeridas,
        url_voltar=url_for("operacoes.menu_bombas_bicos"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/configuracoes/bombas-bicos/excluir/<int:id_bomba_bico>", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CADASTRAR_BOMBAS_BICOS",
    redirecionar_para="operacoes.menu_bombas_bicos",
)
def excluir_bomba_bico(id_bomba_bico):
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM bombas_bicos
            WHERE id_bomba_bico = %s
              AND cod_empresa = %s
        """, (id_bomba_bico, cod_empresa))

        conn.commit()
        flash("Bico excluído com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Não foi possível excluir. Erro: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("operacoes.cadastrar_bombas_bicos"))


@operacoes_bp.route("/configuracoes/bombas-bicos/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_BOMBAS_BICOS",
    redirecionar_para="operacoes.menu_bombas_bicos",
)
def consultar_bombas_bicos():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        filiais = _bombas_bicos_por_filial(cur, cod_empresa)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_bombas_bicos.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filiais=filiais,
        url_voltar=url_for("operacoes.menu_bombas_bicos"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------
# INFORMAR COMPRAS DE COMBUSTÍVEIS
# ---------------------------------------

@operacoes_bp.route("/compras-combustiveis/informar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_MEDICOES",
    redirecionar_para="operacoes.menu_compras_operacoes",
)
def informar_compras_combustiveis():

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    data_sel = (request.values.get("data") or "").strip()
    if not data_sel:
        data_sel = (hoje_br() - timedelta(days=1)).isoformat()
    bloqueada = False

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    resumo_compras = []
    total_geral_qtd = 0
    total_geral_valor = 0
    preco_medio_geral = 0

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        cur.execute("""
            SELECT cod_produto, descricao
            FROM combustiveis
            WHERE cod_empresa = %s
            ORDER BY cod_produto
        """, (cod_empresa,))
        produtos = cur.fetchall() or []

        cur.execute("""
            SELECT id_fornecedor, nome_fornecedor, cidade_base
            FROM fornecedores_combustiveis
            WHERE cod_empresa = %s
              AND ativo = TRUE
            ORDER BY nome_fornecedor
        """, (cod_empresa,))
        fornecedores = cur.fetchall() or []

        coligadas = coligadas_ativas(cur, cod_empresa)

        bloqueada = data_bloqueada(cur, cod_empresa, data_sel)

        if request.method == "POST":
            if bloqueada:
                flash(msg_data_bloqueada(data_sel), "error")
                return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))

            id_compra_txt = (request.form.get("id_compra") or "").strip()
            cod_produto = (request.form.get("cod_produto") or "").strip()
            id_fornecedor = int(request.form.get("id_fornecedor") or 0)

            # a ponta da compra é uma filial nossa OU uma coligada
            cod_filial, id_coligada = parte_do_form(request.form)

            quantidade_comprada = parse_valor_br(request.form.get("quantidade_comprada"))
            preco_unitario = parse_valor_br(request.form.get("preco_unitario"))
            valor_comprado = quantidade_comprada * preco_unitario

            if id_coligada is not None:
                if not coligada_valida(cur, cod_empresa, id_coligada):
                    flash("Coligada inválida.", "error")
                    return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))
            elif cod_filial is None or cod_filial not in codigos_filiais:
                flash("Filial não permitida para este usuário.", "error")
                return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))

            if not cod_produto or not id_fornecedor:
                flash("Informe produto e fornecedor.", "error")
                return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))

            if id_compra_txt and id_compra_txt.isdigit():
                id_compra = int(id_compra_txt)

                cur.execute("""
                    UPDATE compras_combustiveis
                    SET cod_filial = %s,
                        id_coligada = %s,
                        cod_produto = %s,
                        id_fornecedor = %s,
                        quantidade_comprada = %s,
                        preco_unitario = %s,
                        valor_comprado = %s,
                        atualizado_em = NOW()
                    WHERE id_compra = %s
                      AND cod_empresa = %s
                """, (
                    cod_filial,
                    id_coligada,
                    cod_produto,
                    id_fornecedor,
                    quantidade_comprada,
                    preco_unitario,
                    valor_comprado,
                    id_compra,
                    cod_empresa
                ))

                # a quantidade pode ter mudado: fecha ou reabre pelo saldo
                recalcular_status_compra(cur, cod_empresa, id_compra)

            else:
                # Pode haver mais de um pedido do mesmo produto para a mesma
                # ponta no mesmo dia (caminhões e preços diferentes) — cada um
                # é uma linha própria. Antes um índice único + ON CONFLICT
                # fazia o segundo sobrescrever o primeiro, calado. Agora o
                # repetido só entra com a confirmação da tela.
                cur.execute("""
                    SELECT COUNT(*) AS qtd
                    FROM compras_combustiveis
                    WHERE cod_empresa = %s
                      AND data_compra = %s
                      AND cod_produto = %s
                      AND cod_filial IS NOT DISTINCT FROM %s
                      AND id_coligada IS NOT DISTINCT FROM %s
                """, (cod_empresa, data_sel, cod_produto, cod_filial, id_coligada))
                ja_existem = cur.fetchone()["qtd"]

                if ja_existem and request.form.get("confirmar_repetido") != "1":
                    flash(
                        "Já existe pedido deste produto para esta ponta nesta data. "
                        "Confirme a inclusão de mais um pedido.",
                        "error",
                    )
                    return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))

                cur.execute("""
                    INSERT INTO compras_combustiveis (
                        cod_empresa,
                        data_compra,
                        cod_filial,
                        id_coligada,
                        cod_produto,
                        id_fornecedor,
                        quantidade_comprada,
                        preco_unitario,
                        valor_comprado,
                        status,
                        criado_em,
                        atualizado_em
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ABERTA', NOW(), NOW())
                """, (
                    cod_empresa,
                    data_sel,
                    cod_filial,
                    id_coligada,
                    cod_produto,
                    id_fornecedor,
                    quantidade_comprada,
                    preco_unitario,
                    valor_comprado
                ))

            conn.commit()
            flash("Compra salva com sucesso.", "success")
            return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))

        cur.execute("""
            SELECT
                cc.id_compra,
                cc.data_compra,
                cc.cod_filial,
                f.nome_filial,
                cc.id_coligada,
                COALESCE(cg.nome_fantasia, cg.nome) AS nome_coligada,
                cc.cod_produto,
                c.descricao AS produto,
                cc.quantidade_comprada,
                cc.preco_unitario,
                cc.valor_comprado,
                cc.id_fornecedor,
                fc.nome_fornecedor,
                fc.cidade_base,
                COALESCE(cc.status, 'ABERTA') AS status,
                COALESCE(SUM(d.quantidade_descarregada), 0) AS total_descarregado
            FROM compras_combustiveis cc
            LEFT JOIN filiais f
              ON f.cod_empresa = cc.cod_empresa
             AND f.cod_filial = cc.cod_filial
            LEFT JOIN operacoes_coligadas cg
              ON cg.id_coligada = cc.id_coligada
            LEFT JOIN combustiveis c
              ON c.cod_empresa = cc.cod_empresa
             AND c.cod_produto = cc.cod_produto
            LEFT JOIN fornecedores_combustiveis fc
              ON fc.id_fornecedor = cc.id_fornecedor
            LEFT JOIN descarregos_combustiveis d
              ON d.cod_empresa = cc.cod_empresa
             AND d.id_compra = cc.id_compra
            WHERE cc.cod_empresa = %s
              AND cc.data_compra = %s
            GROUP BY
                cc.id_compra,
                cc.data_compra,
                cc.cod_filial,
                f.nome_filial,
                cc.id_coligada,
                cg.nome,
                cg.nome_fantasia,
                cc.cod_produto,
                c.descricao,
                cc.quantidade_comprada,
                cc.preco_unitario,
                cc.valor_comprado,
                cc.id_fornecedor,
                fc.nome_fornecedor,
                fc.cidade_base,
                cc.status
            ORDER BY cc.cod_filial NULLS LAST, cc.cod_produto
        """, (cod_empresa, data_sel))

        compras = cur.fetchall() or []

        resumo_produtos = {}

        for c in compras:
            # compra de coligada aparece na lista, mas fica fora dos totais:
            # o combustível dela não é estoque nosso
            if c["id_coligada"]:
                continue

            cod_produto = str(c["cod_produto"] or "").strip()
            produto = c["produto"] or cod_produto

            qtd = float(c["quantidade_comprada"] or 0)
            valor = float(c["valor_comprado"] or 0)

            if cod_produto not in resumo_produtos:
                resumo_produtos[cod_produto] = {
                    "cod_produto": cod_produto,
                    "produto": produto,
                    "quantidade": 0,
                    "valor": 0,
                    "preco_medio": 0,
                }

            resumo_produtos[cod_produto]["quantidade"] += qtd
            resumo_produtos[cod_produto]["valor"] += valor

            total_geral_qtd += qtd
            total_geral_valor += valor

        for r in resumo_produtos.values():
            if r["quantidade"] > 0:
                r["preco_medio"] = r["valor"] / r["quantidade"]

        resumo_compras = list(resumo_produtos.values())

        if total_geral_qtd > 0:
            preco_medio_geral = total_geral_valor / total_geral_qtd

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar compras: {e}", "error")
        compras = []
        filiais = []
        produtos = []
        fornecedores = []
        coligadas = []
        resumo_compras = []
        total_geral_qtd = 0
        total_geral_valor = 0
        preco_medio_geral = 0

    finally:
        cur.close()
        conn.close()

    return render_template(
        "informar_compras_combustiveis.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_sel=data_sel,
        bloqueada=bloqueada,
        msg_bloqueio=msg_data_bloqueada(data_sel) if bloqueada else "",
        filiais=filiais,
        produtos=produtos,
        fornecedores=fornecedores,
        coligadas=coligadas,
        compras=compras,
        resumo_compras=resumo_compras,
        total_geral_qtd=total_geral_qtd,
        total_geral_valor=total_geral_valor,
        preco_medio_geral=preco_medio_geral,
        url_voltar=url_for("operacoes.menu_compras_operacoes"),
        texto_voltar="← Voltar",
    )

# ---------------------------------------
# CONSULTAR COMPRAS DE COMBUSTÍVEIS
# ---------------------------------------

@operacoes_bp.route("/compras-combustiveis/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_COMPRAS",
    redirecionar_para="operacoes.menu_compras_operacoes",
)
def consultar_compras_combustiveis():

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    data_sel = (request.args.get("data") or "").strip()
    if not data_sel:
        data_sel = (hoje_br() - timedelta(days=1)).isoformat()

    filial_sel_txt = (request.args.get("cod_filial") or "").strip()
    filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    resumo_compras = []
    total_geral_qtd = 0
    total_geral_valor = 0
    preco_medio_geral = 0

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        if filial_sel is not None and tipo_global != "superusuario" and filial_sel not in codigos_filiais:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_compras_combustiveis"))

        filtros = [
            "cc.cod_empresa = %s",
            "cc.data_compra = %s",
        ]
        params = [cod_empresa, data_sel]

        if filial_sel is not None:
            filtros.append("cc.cod_filial = %s")
            params.append(filial_sel)
        elif tipo_global != "superusuario":
            # a compra da coligada não é de filial nenhuma, mas é do grupo:
            # quem enxerga alguma filial enxerga também as coligadas
            filtros.append("(cc.cod_filial = ANY(%s) OR cc.id_coligada IS NOT NULL)")
            params.append(codigos_filiais)

        where_sql = " AND ".join(filtros)

        cur.execute(f"""
            SELECT
                cc.id_compra,
                cc.data_compra,
                cc.cod_filial,
                f.nome_filial,
                cc.id_coligada,
                COALESCE(cg.nome_fantasia, cg.nome) AS nome_coligada,
                cc.cod_produto,
                c.descricao AS produto,
                cc.quantidade_comprada,
                cc.preco_unitario,
                cc.valor_comprado,
                cc.id_fornecedor,
                fc.nome_fornecedor,
                fc.cidade_base,
                COALESCE(cc.status, 'ABERTA') AS status,
                COALESCE(SUM(d.quantidade_descarregada), 0) AS total_descarregado
            FROM compras_combustiveis cc
            LEFT JOIN filiais f
              ON f.cod_empresa = cc.cod_empresa
             AND f.cod_filial = cc.cod_filial
            LEFT JOIN operacoes_coligadas cg
              ON cg.id_coligada = cc.id_coligada
            LEFT JOIN combustiveis c
              ON c.cod_empresa = cc.cod_empresa
             AND c.cod_produto = cc.cod_produto
            LEFT JOIN fornecedores_combustiveis fc
              ON fc.id_fornecedor = cc.id_fornecedor
            LEFT JOIN descarregos_combustiveis d
              ON d.cod_empresa = cc.cod_empresa
             AND d.id_compra = cc.id_compra
            WHERE {where_sql}
            GROUP BY
                cc.id_compra,
                cc.data_compra,
                cc.cod_filial,
                f.nome_filial,
                cc.id_coligada,
                cg.nome,
                cg.nome_fantasia,
                cc.cod_produto,
                c.descricao,
                cc.quantidade_comprada,
                cc.preco_unitario,
                cc.valor_comprado,
                cc.id_fornecedor,
                fc.nome_fornecedor,
                fc.cidade_base,
                cc.status
            ORDER BY cc.cod_filial NULLS LAST, cc.cod_produto
        """, params)

        compras = cur.fetchall() or []

        resumo_produtos = {}

        for c in compras:
            # a compra da coligada é listada, mas não soma: não é compra nossa
            if c["id_coligada"]:
                continue

            cod_produto = str(c["cod_produto"] or "").strip()
            produto = c["produto"] or cod_produto

            qtd = float(c["quantidade_comprada"] or 0)
            valor = float(c["valor_comprado"] or 0)

            if cod_produto not in resumo_produtos:
                resumo_produtos[cod_produto] = {
                    "cod_produto": cod_produto,
                    "produto": produto,
                    "quantidade": 0,
                    "valor": 0,
                    "preco_medio": 0,
                }

            resumo_produtos[cod_produto]["quantidade"] += qtd
            resumo_produtos[cod_produto]["valor"] += valor

            total_geral_qtd += qtd
            total_geral_valor += valor

        for r in resumo_produtos.values():
            if r["quantidade"] > 0:
                r["preco_medio"] = r["valor"] / r["quantidade"]

        resumo_compras = list(resumo_produtos.values())

        if total_geral_qtd > 0:
            preco_medio_geral = total_geral_valor / total_geral_qtd

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar compras: {e}", "error")
        compras = []
        filiais = []
        resumo_compras = []
        total_geral_qtd = 0
        total_geral_valor = 0
        preco_medio_geral = 0

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_compras_combustiveis.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_sel=data_sel,
        filial_sel=filial_sel,
        filiais=filiais,
        compras=compras,
        resumo_compras=resumo_compras,
        total_geral_qtd=total_geral_qtd,
        total_geral_valor=total_geral_valor,
        preco_medio_geral=preco_medio_geral,
        url_voltar=url_for("operacoes.menu_compras_operacoes"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------
# COMPRAS EM TRÂNSITO
# ---------------------------------------

@operacoes_bp.route("/compras-combustiveis/transito")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_COMPRAS_TRANSITO",
    redirecionar_para="operacoes.menu_compras_operacoes",
)
def consultar_compras_transito():
    """Toda compra com saldo a descarregar, sem filtro de data: comprada e
    ainda não descarregada, ou descarregada só em parte. É o que está
    pendente. Saldo = comprado − Σ descarregos, calculado aqui (nunca pelo
    status, que é só um rótulo)."""
    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    filial_sel_txt = (request.args.get("cod_filial") or "").strip()
    filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    compras = []
    filiais = []
    resumo = []
    total_saldo = 0
    total_valor_saldo = 0

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
        filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        if filial_sel is not None and filial_sel not in codigos_filiais:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_compras_transito"))

        filtros = ["cc.cod_empresa = %s"]
        params = [cod_empresa, cod_empresa]

        if filial_sel is not None:
            filtros.append("cc.cod_filial = %s")
            params.append(filial_sel)
        elif tipo_global != "superusuario":
            # a compra da coligada não é de filial nenhuma, mas é do grupo:
            # quem enxerga alguma filial enxerga também as coligadas
            filtros.append("(cc.cod_filial = ANY(%s) OR cc.id_coligada IS NOT NULL)")
            params.append(codigos_filiais)

        where_sql = " AND ".join(filtros)

        cur.execute(f"""
            SELECT
                cc.id_compra,
                cc.data_compra,
                cc.cod_filial,
                f.nome_filial,
                cc.id_coligada,
                COALESCE(cg.nome_fantasia, cg.nome) AS nome_coligada,
                cc.cod_produto,
                c.descricao AS produto,
                fc.nome_fornecedor,
                cc.quantidade_comprada,
                cc.preco_unitario,
                COALESCE(d.total_descarregado, 0) AS total_descarregado,
                cc.quantidade_comprada - COALESCE(d.total_descarregado, 0) AS saldo
            FROM compras_combustiveis cc
            LEFT JOIN (
                SELECT id_compra, SUM(quantidade_descarregada) AS total_descarregado
                FROM descarregos_combustiveis
                WHERE cod_empresa = %s
                GROUP BY id_compra
            ) d ON d.id_compra = cc.id_compra
            LEFT JOIN filiais f
              ON f.cod_empresa = cc.cod_empresa
             AND f.cod_filial = cc.cod_filial
            LEFT JOIN operacoes_coligadas cg
              ON cg.id_coligada = cc.id_coligada
            LEFT JOIN combustiveis c
              ON c.cod_empresa = cc.cod_empresa
             AND c.cod_produto = cc.cod_produto
            LEFT JOIN fornecedores_combustiveis fc
              ON fc.id_fornecedor = cc.id_fornecedor
            WHERE {where_sql}
              AND cc.quantidade_comprada - COALESCE(d.total_descarregado, 0) > 0
            ORDER BY cc.data_compra, cc.cod_filial NULLS LAST, cc.cod_produto, cc.id_compra
        """, params)

        compras = cur.fetchall() or []

        hoje = hoje_br()
        resumo_produtos = {}

        for c in compras:
            c["dias"] = (hoje - c["data_compra"]).days
            c["valor_saldo"] = float(c["saldo"] or 0) * float(c["preco_unitario"] or 0)

            # a compra da coligada é listada, mas não soma: não é compra nossa
            if c["id_coligada"]:
                continue

            cod_produto = str(c["cod_produto"] or "").strip()
            r = resumo_produtos.setdefault(cod_produto, {
                "produto": c["produto"] or cod_produto,
                "compras": 0,
                "saldo": 0,
                "valor_saldo": 0,
            })
            r["compras"] += 1
            r["saldo"] += float(c["saldo"] or 0)
            r["valor_saldo"] += c["valor_saldo"]

            total_saldo += float(c["saldo"] or 0)
            total_valor_saldo += c["valor_saldo"]

        resumo = sorted(resumo_produtos.values(), key=lambda r: r["produto"])

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar compras em trânsito: {e}", "error")
        compras = []
        resumo = []
        total_saldo = 0
        total_valor_saldo = 0

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_compras_transito.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filiais=filiais,
        filial_sel=filial_sel,
        compras=compras,
        resumo=resumo,
        total_saldo=total_saldo,
        total_valor_saldo=total_valor_saldo,
        url_voltar=url_for("operacoes.menu_compras_operacoes"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------
# CONSULTAR RESUMO DE COMPRAS DE COMBUSTÍVEIS
# ---------------------------------------

@operacoes_bp.route("/compras-combustiveis/resumo")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_RESUMO_COMPRAS",
    redirecionar_para="operacoes.menu_compras_operacoes",
)
def consultar_resumo_compras_combustiveis():

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    hoje = hoje_br()

    ano_sel_txt = (request.args.get("ano") or "").strip()
    mes_sel_txt = (request.args.get("mes") or "").strip()

    ano_sel = int(ano_sel_txt) if ano_sel_txt.isdigit() else hoje.year
    mes_sel = int(mes_sel_txt) if mes_sel_txt.isdigit() else hoje.month

    if mes_sel < 1 or mes_sel > 12:
        mes_sel = hoje.month

    data_ini = date(ano_sel, mes_sel, 1)

    if mes_sel == 12:
        data_fim = date(ano_sel + 1, 1, 1)
    else:
        data_fim = date(ano_sel, mes_sel + 1, 1)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais_colunas = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais_colunas = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais_colunas]

        filtros_filiais = ""
        params_filiais = []

        if tipo_global != "superusuario":
            filtros_filiais = "AND cc.cod_filial = ANY(%s)"
            params_filiais.append(codigos_filiais)

        cur.execute(f"""
            SELECT
                cc.data_compra,
                cc.cod_filial,
                SUM(COALESCE(cc.valor_comprado, 0)) AS valor_total
            FROM compras_combustiveis cc
            WHERE cc.cod_empresa = %s
              AND cc.data_compra >= %s
              AND cc.data_compra < %s
              AND cc.cod_filial IS NOT NULL
              {filtros_filiais}
            GROUP BY cc.data_compra, cc.cod_filial
            ORDER BY cc.data_compra, cc.cod_filial
        """, [cod_empresa, data_ini, data_fim] + params_filiais)

        rows = cur.fetchall() or []

        valores = {}
        totais_filiais = {int(f["cod_filial"]): 0 for f in filiais_colunas}
        total_geral = 0

        for r in rows:
            data_compra = r["data_compra"]
            cod_filial = int(r["cod_filial"])
            valor = float(r["valor_total"] or 0)

            valores[(data_compra, cod_filial)] = valor
            totais_filiais[cod_filial] = totais_filiais.get(cod_filial, 0) + valor
            total_geral += valor

        linhas = []
        dia_atual = data_ini

        while dia_atual < data_fim:
            valores_dia = []
            total_dia = 0

            for f in filiais_colunas:
                cod_filial = int(f["cod_filial"])
                valor = valores.get((dia_atual, cod_filial), 0)
                valores_dia.append(valor)
                total_dia += valor

            linhas.append({
                "data": dia_atual,
                "total": total_dia,
                "valores": valores_dia,
            })

            dia_atual = dia_atual + timedelta(days=1)

        total_colunas = [
            totais_filiais.get(int(f["cod_filial"]), 0)
            for f in filiais_colunas
        ]

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar resumo de compras: {e}", "error")
        filiais_colunas = []
        linhas = []
        total_colunas = []
        total_geral = 0

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_resumo_compras_combustiveis.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        ano_sel=ano_sel,
        mes_sel=mes_sel,
        filiais_colunas=filiais_colunas,
        linhas=linhas,
        total_colunas=total_colunas,
        total_geral=total_geral,
        url_voltar=url_for("operacoes.menu_compras_operacoes"),
        texto_voltar="← Voltar",
    )

# ---------------------------------------
# EXCLUIR COMPRA DE COMBUSTÍVEL
# ---------------------------------------

@operacoes_bp.route("/compras-combustiveis/excluir/<int:id_compra>", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_MEDICOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def excluir_compra_combustivel(id_compra):
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    data_sel = (request.form.get("data") or date.today().isoformat()).strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        # a trava vale pela data da própria compra, não pela data em tela
        cur.execute("""
            SELECT data_compra
            FROM compras_combustiveis
            WHERE id_compra = %s
              AND cod_empresa = %s
        """, (id_compra, cod_empresa))
        linha = cur.fetchone()

        if linha and data_bloqueada(cur, cod_empresa, linha[0]):
            flash(msg_data_bloqueada(linha[0]), "error")
            return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))

        cur.execute("""
            DELETE FROM compras_combustiveis
            WHERE id_compra = %s
              AND cod_empresa = %s
        """, (id_compra, cod_empresa))

        conn.commit()
        flash("Compra excluída com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao excluir compra: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("operacoes.informar_compras_combustiveis", data=data_sel))


# ---------------------------------------
# INFORMAR DESCARREGOS DE COMBUSTÍVEIS
# ---------------------------------------

@operacoes_bp.route("/descarregos-combustiveis/informar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_MEDICOES",
    redirecionar_para="operacoes.menu_descarregos",
)
def informar_descarregos_combustiveis():

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    data_sel = (request.values.get("data") or "").strip()
    if not data_sel:
        data_sel = (hoje_br() - timedelta(days=1)).isoformat()
    bloqueada = False

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        # -----------------------------------
        # FILIAIS
        # -----------------------------------
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        coligadas = coligadas_ativas(cur, cod_empresa)

        # -----------------------------------
        # COMPRAS COM SALDO
        # -----------------------------------
        cur.execute("""
            SELECT
                cc.id_compra,
                cc.data_compra,
                cc.cod_filial,
                f.nome_filial,
                cc.id_coligada,
                COALESCE(cg.nome_fantasia, cg.nome) AS nome_coligada,
                cc.cod_produto,
                c.descricao AS produto,
                cc.quantidade_comprada,
                COALESCE(SUM(d.quantidade_descarregada), 0) AS total_descarregado,
                (cc.quantidade_comprada - COALESCE(SUM(d.quantidade_descarregada), 0)) AS saldo
            FROM compras_combustiveis cc
            LEFT JOIN filiais f ON f.cod_empresa = cc.cod_empresa AND f.cod_filial = cc.cod_filial
            LEFT JOIN operacoes_coligadas cg ON cg.id_coligada = cc.id_coligada
            LEFT JOIN combustiveis c ON c.cod_empresa = cc.cod_empresa AND c.cod_produto = cc.cod_produto
            LEFT JOIN descarregos_combustiveis d ON d.id_compra = cc.id_compra

            WHERE cc.cod_empresa = %s
              AND (cc.cod_filial = ANY(%s) OR cc.id_coligada IS NOT NULL)
              AND cc.status = 'ABERTA'

            GROUP BY
                cc.id_compra, cc.data_compra, cc.cod_filial,
                f.nome_filial, cc.id_coligada, cg.nome, cg.nome_fantasia,
                cc.cod_produto, c.descricao,
                cc.quantidade_comprada

            HAVING (cc.quantidade_comprada - COALESCE(SUM(d.quantidade_descarregada), 0)) > 0

            ORDER BY cc.data_compra DESC
        """, (cod_empresa, codigos_filiais))

        compras = cur.fetchall() or []

        # -----------------------------------
        # POST (SALVAR DESCARREGO)
        # -----------------------------------
        bloqueada = data_bloqueada(cur, cod_empresa, data_sel)

        if request.method == "POST":
            if bloqueada:
                flash(msg_data_bloqueada(data_sel), "error")
                return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            id_compra_txt = (request.form.get("id_compra") or "").strip()
            quantidade_txt = (request.form.get("quantidade_descarregada") or "0").strip()

            # a ponta da descarga é uma filial nossa, uma coligada OU uma
            # venda extra (combustível vendido direto da carga)
            cod_filial_descarga, id_coligada_descarga = parte_do_form(
                request.form, "parte_descarga"
            )
            id_venda_extra = id_venda_extra_do_form(request.form, "parte_descarga")

            if not id_compra_txt.isdigit():
                flash("Selecione uma compra válida.", "error")
                return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            if cod_filial_descarga is None and id_coligada_descarga is None and id_venda_extra is None:
                flash("Selecione o destino da descarga.", "error")
                return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            id_compra = int(id_compra_txt)
            quantidade_descarregada = parse_valor_br(quantidade_txt)

            if quantidade_descarregada <= 0:
                flash("Informe uma quantidade maior que zero.", "error")
                return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            if id_venda_extra is not None:
                pass  # conferida abaixo, com a venda travada
            elif id_coligada_descarga is not None:
                if not coligada_valida(cur, cod_empresa, id_coligada_descarga):
                    flash("Coligada inválida.", "error")
                    return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))
            elif cod_filial_descarga not in codigos_filiais:
                flash("Filial de descarga não permitida.", "error")
                return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            # Buscar dados da compra. O FOR UPDATE segura a compra até o commit:
            # dois envios simultâneos (clique duplo, duas abas) liam o mesmo
            # saldo e gravavam o descarrego duas vezes.
            cur.execute("""
                SELECT
                    id_compra,
                    cod_produto,
                    quantidade_comprada
                FROM compras_combustiveis
                WHERE id_compra = %s
                  AND cod_empresa = %s
                FOR UPDATE
            """, (id_compra, cod_empresa))

            compra = cur.fetchone()

            if not compra:
                flash("Compra não encontrada.", "error")
                return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            cur.execute("""
                SELECT COALESCE(SUM(quantidade_descarregada), 0) AS total_descarregado
                FROM descarregos_combustiveis
                WHERE id_compra = %s
                  AND cod_empresa = %s
            """, (id_compra, cod_empresa))

            saldo_compra = float(compra["quantidade_comprada"] or 0) - float(
                cur.fetchone()["total_descarregado"] or 0
            )

            if round(quantidade_descarregada, 2) > round(saldo_compra, 2):
                conn.rollback()
                if saldo_compra <= 0:
                    flash(f"A compra {id_compra} já foi toda descarregada.", "error")
                else:
                    flash(
                        f"Quantidade maior que o saldo a descarregar da compra {id_compra} "
                        f"({formatar_numero_br(saldo_compra)} L).",
                        "error",
                    )
                return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            cod_produto = str(compra["cod_produto"]).strip()

            if id_venda_extra is not None:
                # A venda fica travada até o commit: dois descarregos ao mesmo
                # tempo para a mesma venda — o índice único também recusa.
                venda = venda_extra_travada(cur, cod_empresa, id_venda_extra)
                erro_venda = None
                if not venda:
                    erro_venda = "Venda extra não encontrada."
                elif venda["id_descarrego"]:
                    erro_venda = (
                        f"Esta venda extra já está ligada ao descarrego "
                        f"{venda['id_descarrego']}."
                    )
                elif int(venda["cod_filial"]) not in codigos_filiais:
                    erro_venda = "A venda extra é de um posto que você não acessa."
                elif venda["cod_produto"] != cod_produto:
                    erro_venda = (
                        f"O produto da venda extra ({venda['descricao']}) não é o "
                        f"combustível da compra {id_compra}."
                    )
                elif round(float(venda["quantidade"] or 0), 2) != round(quantidade_descarregada, 2):
                    erro_venda = (
                        f"A quantidade do descarrego tem que ser a da venda extra "
                        f"({formatar_numero_br(float(venda['quantidade']))} L)."
                    )
                elif venda["data"].isoformat() != data_sel:
                    # mesma data, senão o estoque do posto fecharia com sobra
                    # num dia e perda no outro (e o trânsito ficaria errado)
                    erro_venda = (
                        f"A venda extra é de {venda['data'].strftime('%d/%m/%Y')}: "
                        "lance o descarrego nessa data."
                    )
                if erro_venda:
                    conn.rollback()
                    flash(erro_venda, "error")
                    return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))
                # parte_do_form não conhece 'V:' e devolve (None, None)
                cod_filial_descarga = id_coligada_descarga = None

            if cod_filial_descarga is not None:
                aviso_tanque = aviso_filial_sem_tanque(
                    cur, cod_empresa, cod_filial_descarga, cod_produto
                )
                if aviso_tanque:
                    conn.rollback()
                    flash(aviso_tanque, "error")
                    return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

            # INSERT REAL NA TABELA DE DESCARREGOS
            cur.execute("""
                INSERT INTO descarregos_combustiveis (
                    cod_empresa,
                    data_descarrego,
                    id_compra,
                    cod_filial_descarga,
                    id_coligada,
                    id_venda_extra,
                    cod_produto,
                    quantidade_descarregada,
                    criado_em,
                    atualizado_em
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
                RETURNING id_descarrego
            """, (
                cod_empresa,
                data_sel,
                id_compra,
                cod_filial_descarga,
                id_coligada_descarga,
                id_venda_extra,
                cod_produto,
                quantidade_descarregada
            ))

            novo = cur.fetchone()
            id_descarrego_gerado = novo["id_descarrego"]

            recalcular_status_compra(cur, cod_empresa, id_compra)

            conn.commit()

            flash(f"Descarrego {id_descarrego_gerado} salvo com sucesso.", "success")
            return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

        # -----------------------------------
        # LISTA DESCARREGOS
        # -----------------------------------
        cur.execute("""
            SELECT
                d.id_descarrego,
                d.data_descarrego,
                d.id_compra,
                d.cod_filial_descarga,
                fd.nome_filial AS nome_filial_descarga,
                d.id_coligada AS id_coligada_descarga,
                COALESCE(cgd.nome_fantasia, cgd.nome) AS nome_coligada_descarga,
                d.id_venda_extra,
                ve.data AS data_venda_extra,
                ve.cod_filial AS cod_filial_venda_extra,
                fv.nome_filial AS nome_filial_venda_extra,
                ve.observacao AS observacao_venda_extra,
                cc.id_coligada AS id_coligada_compra,
                COALESCE(cgc.nome_fantasia, cgc.nome) AS nome_coligada_compra,
                d.cod_produto,
                c.descricao AS produto,
                d.quantidade_descarregada,

                cc.data_compra,
                cc.cod_filial AS cod_filial_compra,
                fc.nome_filial AS nome_filial_compra,

                fo.nome_fornecedor,
                fo.cidade_base

            FROM descarregos_combustiveis d

            LEFT JOIN compras_combustiveis cc
              ON cc.cod_empresa = d.cod_empresa
             AND cc.id_compra = d.id_compra

            LEFT JOIN filiais fd
              ON fd.cod_empresa = d.cod_empresa
             AND fd.cod_filial = d.cod_filial_descarga

            LEFT JOIN operacoes_coligadas cgd
              ON cgd.id_coligada = d.id_coligada

            LEFT JOIN vendas_diarias ve
              ON ve.id = d.id_venda_extra

            LEFT JOIN filiais fv
              ON fv.cod_empresa = ve.cod_empresa
             AND fv.cod_filial = ve.cod_filial

            LEFT JOIN operacoes_coligadas cgc
              ON cgc.id_coligada = cc.id_coligada

            LEFT JOIN filiais fc
              ON fc.cod_empresa = cc.cod_empresa
             AND fc.cod_filial = cc.cod_filial

            LEFT JOIN combustiveis c
              ON c.cod_empresa = d.cod_empresa
             AND c.cod_produto = d.cod_produto

            LEFT JOIN fornecedores_combustiveis fo
              ON fo.cod_empresa = cc.cod_empresa
             AND fo.id_fornecedor = cc.id_fornecedor

            WHERE d.cod_empresa = %s
              AND d.data_descarrego = %s

            ORDER BY d.id_descarrego
        """, (cod_empresa, data_sel))

        descarregos = cur.fetchall() or []

        # A opção "Venda Extra" só aparece quando há venda extra esperando
        # descarrego (dos postos do usuário).
        vendas_extras = vendas_extras_sem_descarrego(cur, cod_empresa, codigos_filiais)
        for v in vendas_extras:
            v["data_iso"] = v["data"].isoformat()

    except Exception as e:
        conn.rollback()
        flash(f"Erro: {e}", "error")
        filiais = []
        compras = []
        descarregos = []
        coligadas = []
        vendas_extras = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "informar_descarregos_combustiveis.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_sel=data_sel,
        bloqueada=bloqueada,
        msg_bloqueio=msg_data_bloqueada(data_sel) if bloqueada else "",
        filiais=filiais,
        coligadas=coligadas,
        compras=compras,
        descarregos=descarregos,
        vendas_extras=vendas_extras,
        url_voltar=url_for("operacoes.menu_descarregos"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------
# CONSULTAR DESCARREGOS DE COMBUSTÍVEIS
# ---------------------------------------

@operacoes_bp.route("/descarregos-combustiveis/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_DESCARREGOS",
    redirecionar_para="operacoes.menu_descarregos",
)
def consultar_descarregos_combustiveis():

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    data_sel = (request.args.get("data") or "").strip()
    if not data_sel:
        data_sel = (hoje_br() - timedelta(days=1)).isoformat()

    filial_sel_txt = (request.args.get("cod_filial") or "").strip()
    filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        if filial_sel is not None and tipo_global != "superusuario" and filial_sel not in codigos_filiais:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_descarregos_combustiveis"))

        filtros = [
            "d.cod_empresa = %s",
            "d.data_descarrego = %s"
        ]
        params = [cod_empresa, data_sel]

        if filial_sel is not None:
            # a venda extra conta no posto dela
            filtros.append("(d.cod_filial_descarga = %s OR ve.cod_filial = %s)")
            params.extend([filial_sel, filial_sel])
        elif tipo_global != "superusuario":
            # descarrego na coligada não é de filial nenhuma, mas é do grupo
            filtros.append(
                "(d.cod_filial_descarga = ANY(%s) OR d.id_coligada IS NOT NULL"
                " OR ve.cod_filial = ANY(%s))"
            )
            params.extend([codigos_filiais, codigos_filiais])

        where_sql = " AND ".join(filtros)

        cur.execute(f"""
            SELECT
                d.id_descarrego,
                d.data_descarrego,
                d.id_compra,
                d.cod_filial_descarga,
                fd.nome_filial AS nome_filial_descarga,
                d.id_coligada AS id_coligada_descarga,
                COALESCE(cgd.nome_fantasia, cgd.nome) AS nome_coligada_descarga,
                d.id_venda_extra,
                ve.data AS data_venda_extra,
                ve.cod_filial AS cod_filial_venda_extra,
                fv.nome_filial AS nome_filial_venda_extra,
                ve.observacao AS observacao_venda_extra,
                cc.id_coligada AS id_coligada_compra,
                COALESCE(cgc.nome_fantasia, cgc.nome) AS nome_coligada_compra,
                d.cod_produto,
                c.descricao AS produto,
                d.quantidade_descarregada,

                cc.data_compra,
                cc.cod_filial AS cod_filial_compra,
                fc.nome_filial AS nome_filial_compra,

                fo.nome_fornecedor,
                fo.cidade_base

            FROM descarregos_combustiveis d

            LEFT JOIN compras_combustiveis cc
              ON cc.cod_empresa = d.cod_empresa
             AND cc.id_compra = d.id_compra

            LEFT JOIN operacoes_coligadas cgd
              ON cgd.id_coligada = d.id_coligada

            LEFT JOIN vendas_diarias ve
              ON ve.id = d.id_venda_extra

            LEFT JOIN filiais fv
              ON fv.cod_empresa = ve.cod_empresa
             AND fv.cod_filial = ve.cod_filial

            LEFT JOIN operacoes_coligadas cgc
              ON cgc.id_coligada = cc.id_coligada

            LEFT JOIN filiais fd
              ON fd.cod_empresa = d.cod_empresa
             AND fd.cod_filial = d.cod_filial_descarga

            LEFT JOIN filiais fc
              ON fc.cod_empresa = cc.cod_empresa
             AND fc.cod_filial = cc.cod_filial

            LEFT JOIN combustiveis c
              ON c.cod_empresa = d.cod_empresa
             AND c.cod_produto = d.cod_produto

            LEFT JOIN fornecedores_combustiveis fo
              ON fo.cod_empresa = cc.cod_empresa
             AND fo.id_fornecedor = cc.id_fornecedor

            WHERE {where_sql}

            ORDER BY
                COALESCE(d.cod_filial_descarga, ve.cod_filial) NULLS LAST,
                d.id_descarrego
        """, params)

        descarregos = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar descarregos: {e}", "error")
        descarregos = []
        filiais = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_descarregos_combustiveis.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_sel=data_sel,
        filial_sel=filial_sel,
        filiais=filiais,
        descarregos=descarregos,
        url_voltar=url_for("operacoes.menu_descarregos"),
        texto_voltar="← Voltar",
    )


# ---------------------------------------
# CONSULTAR RESUMO DE DESCARREGOS
# ---------------------------------------

@operacoes_bp.route("/descarregos-combustiveis/resumo")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_RESUMO_DESCARREGOS",
    redirecionar_para="operacoes.menu_descarregos",
)
def consultar_resumo_descarregos_combustiveis():

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    hoje = hoje_br()

    ano_sel_txt = (request.args.get("ano") or "").strip()
    mes_sel_txt = (request.args.get("mes") or "").strip()

    ano_sel = int(ano_sel_txt) if ano_sel_txt.isdigit() else hoje.year
    mes_sel = int(mes_sel_txt) if mes_sel_txt.isdigit() else hoje.month

    if mes_sel < 1 or mes_sel > 12:
        mes_sel = hoje.month

    data_ini = date(ano_sel, mes_sel, 1)

    if mes_sel == 12:
        data_fim = date(ano_sel + 1, 1, 1)
    else:
        data_fim = date(ano_sel, mes_sel + 1, 1)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais_colunas = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais_colunas = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais_colunas]

        filtro_filiais = ""
        params_filiais = []

        if tipo_global != "superusuario":
            filtro_filiais = "AND d.cod_filial_descarga = ANY(%s)"
            params_filiais.append(codigos_filiais)

        cur.execute(f"""
            SELECT
                d.data_descarrego,
                d.cod_filial_descarga AS cod_filial,
                SUM(COALESCE(d.quantidade_descarregada, 0)) AS valor_total
            FROM descarregos_combustiveis d
            WHERE d.cod_empresa = %s
              AND d.data_descarrego >= %s
              AND d.data_descarrego < %s
              AND d.cod_filial_descarga IS NOT NULL
              {filtro_filiais}
            GROUP BY d.data_descarrego, d.cod_filial_descarga
            ORDER BY d.data_descarrego, d.cod_filial_descarga
        """, [cod_empresa, data_ini, data_fim] + params_filiais)

        rows = cur.fetchall() or []

        valores = {}
        totais_filiais = {int(f["cod_filial"]): 0 for f in filiais_colunas}
        total_geral = 0

        for r in rows:
            data_desc = r["data_descarrego"]
            cod_filial = int(r["cod_filial"])
            valor = float(r["valor_total"] or 0)

            valores[(data_desc, cod_filial)] = valor
            totais_filiais[cod_filial] = totais_filiais.get(cod_filial, 0) + valor
            total_geral += valor

        linhas = []
        dia_atual = data_ini

        while dia_atual < data_fim:
            valores_dia = []
            total_dia = 0

            for f in filiais_colunas:
                cod_filial = int(f["cod_filial"])
                valor = valores.get((dia_atual, cod_filial), 0)
                valores_dia.append(valor)
                total_dia += valor

            linhas.append({
                "data": dia_atual,
                "total": total_dia,
                "valores": valores_dia,
            })

            dia_atual = dia_atual + timedelta(days=1)

        total_colunas = [
            totais_filiais.get(int(f["cod_filial"]), 0)
            for f in filiais_colunas
        ]

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar resumo de descarregos: {e}", "error")
        filiais_colunas = []
        linhas = []
        total_colunas = []
        total_geral = 0

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_resumo_descarregos_combustiveis.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        ano_sel=ano_sel,
        mes_sel=mes_sel,
        filiais_colunas=filiais_colunas,
        linhas=linhas,
        total_colunas=total_colunas,
        total_geral=total_geral,
        url_voltar=url_for("operacoes.menu_descarregos"),
        texto_voltar="← Voltar",
    )
# ---------------------------------------
# EXCLUIR DESCARREGO DE COMBUSTÍVEL
# ---------------------------------------

@operacoes_bp.route("/descarregos-combustiveis/excluir/<int:id_descarrego>", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_MEDICOES",
    redirecionar_para="operacoes.menu_operacoes",
)

def excluir_descarrego_combustivel(id_descarrego):
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    data_sel = (request.form.get("data") or date.today().isoformat()).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT id_compra, data_descarrego
            FROM descarregos_combustiveis
            WHERE id_descarrego = %s
              AND cod_empresa = %s
        """, (id_descarrego, cod_empresa))

        row = cur.fetchone()

        if not row:
            flash("Descarrego não encontrado.", "error")
            return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

        # a trava vale pela data do próprio descarrego, não pela data em tela
        if data_bloqueada(cur, cod_empresa, row["data_descarrego"]):
            flash(msg_data_bloqueada(row["data_descarrego"]), "error")
            return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))

        id_compra = row["id_compra"]

        cur.execute("""
            DELETE FROM descarregos_combustiveis
            WHERE id_descarrego = %s
              AND cod_empresa = %s
        """, (id_descarrego, cod_empresa))

        recalcular_status_compra(cur, cod_empresa, id_compra)

        conn.commit()
        flash("Descarrego excluído com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao excluir descarrego: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("operacoes.informar_descarregos_combustiveis", data=data_sel))


DIAS_SEMANA_BR = ["Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira",
                  "Sexta-feira", "Sábado", "Domingo"]


@operacoes_bp.route("/api/compras/<int:id_compra>/descarregos", methods=["GET"])
def api_descarregos_da_compra(id_compra):
    """Os descarregos de uma compra — a janela da coluna Descarregos em
    Informar Compras e em Compras em Trânsito. A data do descarrego costuma
    ser outra que a da compra (e o lançamento, outra ainda), e sem isso não
    havia como achá-lo."""
    if "id_usuario" not in session or "cod_empresa" not in session:
        return {"ok": False, "erro": "Sessão expirada."}, 401

    cod_empresa = str(session.get("cod_empresa") or "").strip()

    # serve as três telas: quem abre qualquer uma delas pode ver a janela
    # (Informar Compras usa INFORMAR_MEDICOES)
    if session.get("tipo_global") != "superusuario" and not any(
        usuario_tem_permissao(session["id_usuario"], cod_empresa, "OPERACOES", opcao)
        for opcao in ("INFORMAR_MEDICOES", "CONSULTAR_COMPRAS", "CONSULTAR_COMPRAS_TRANSITO")
    ):
        return {"ok": False, "erro": "Sem permissão."}, 403

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cc.id_compra, cc.quantidade_comprada
            FROM compras_combustiveis cc
            WHERE cc.id_compra = %s
              AND cc.cod_empresa = %s
        """, (id_compra, cod_empresa))
        compra = cur.fetchone()

        if not compra:
            return {"ok": False, "erro": "Compra não encontrada."}, 404

        cur.execute("""
            SELECT
                d.id_descarrego,
                d.data_descarrego,
                d.cod_filial_descarga,
                f.nome_filial,
                d.id_coligada,
                COALESCE(cg.nome_fantasia, cg.nome) AS nome_coligada,
                d.id_venda_extra,
                ve.data AS data_venda_extra,
                ve.cod_filial AS cod_filial_venda_extra,
                fv.nome_filial AS nome_filial_venda_extra,
                d.quantidade_descarregada,
                d.criado_em
            FROM descarregos_combustiveis d
            LEFT JOIN filiais f
              ON f.cod_empresa = d.cod_empresa
             AND f.cod_filial = d.cod_filial_descarga
            LEFT JOIN operacoes_coligadas cg
              ON cg.id_coligada = d.id_coligada
            LEFT JOIN vendas_diarias ve
              ON ve.id = d.id_venda_extra
            LEFT JOIN filiais fv
              ON fv.cod_empresa = ve.cod_empresa
             AND fv.cod_filial = ve.cod_filial
            WHERE d.id_compra = %s
              AND d.cod_empresa = %s
            ORDER BY d.data_descarrego, d.id_descarrego
        """, (id_compra, cod_empresa))
        linhas = cur.fetchall() or []
    finally:
        cur.close()
        conn.close()

    descarregos = []
    for d in linhas:
        tipo = "filial"
        if d["id_venda_extra"]:
            tipo = "venda_extra"
            ponta = (
                f"Venda extra: {d['data_venda_extra'].strftime('%d/%m/%Y')} · "
                f"{d['cod_filial_venda_extra']} - {d['nome_filial_venda_extra'] or ''}"
            ).strip()
        elif d["id_coligada"]:
            tipo = "coligada"
            ponta = f"Coligada: {d['nome_coligada']}"
        else:
            ponta = f"{d['cod_filial_descarga']} - {d['nome_filial'] or ''}".strip()

        # criado_em vem do NOW() do banco, que roda em UTC
        lancado = None
        if d["criado_em"]:
            lancado = (
                d["criado_em"].replace(tzinfo=ZoneInfo("UTC"))
                .astimezone(ZoneInfo("America/Sao_Paulo"))
                .strftime("%d/%m/%Y %H:%M")
            )

        descarregos.append({
            "id_descarrego": d["id_descarrego"],
            "data_iso": d["data_descarrego"].isoformat(),
            "data": d["data_descarrego"].strftime("%d/%m/%Y"),
            "dia_semana": DIAS_SEMANA_BR[d["data_descarrego"].weekday()],
            "ponta": ponta,
            "tipo": tipo,
            "quantidade": float(d["quantidade_descarregada"] or 0),
            "lancado_em": lancado,
        })

    return {
        "ok": True,
        "id_compra": compra["id_compra"],
        "quantidade_comprada": float(compra["quantidade_comprada"] or 0),
        "descarregos": descarregos,
    }

# ---------------------------------------
# CONSULTAR ESTOQUES
# ---------------------------------------

import math

@operacoes_bp.route("/estoques/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_MEDICOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def consultar_estoques():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    data_sel = (request.args.get("data") or "").strip()

    if not data_sel:
        data_sel = hoje_br().isoformat()

    data_base = date.fromisoformat(data_sel)
    data_anterior = data_base - timedelta(days=1)

    mostrar_indicadores_compra = data_base == hoje_br()

    areas = []
    area_sel = request.args.get("area", type=int)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if tipo_global == "superusuario":
            codigos_filiais = None
        else:
            codigos_filiais = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not codigos_filiais:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

        # Só as áreas com algum posto que o usuário enxerga; área fora dessa
        # lista na URL volta para todas.
        cur.execute("""
            SELECT a.id_area, a.nome_area,
                   array_agg(f.cod_filial) AS filiais
              FROM areas a
              JOIN areas_filiais af
                ON af.id_area = a.id_area
               AND af.cod_empresa = a.cod_empresa
              JOIN filiais f
                ON f.cod_empresa = af.cod_empresa
               AND f.cod_filial = af.cod_filial
             WHERE a.cod_empresa = %s
               AND a.ativo = TRUE
               AND f.ativo = TRUE
               AND (%s::integer[] IS NULL OR f.cod_filial = ANY(%s::integer[]))
             GROUP BY a.id_area, a.nome_area
             ORDER BY a.nome_area
        """, (cod_empresa, codigos_filiais, codigos_filiais))
        areas = cur.fetchall()

        filiais_da_area = next(
            (a["filiais"] for a in areas if a["id_area"] == area_sel), None
        )
        if filiais_da_area is None:
            area_sel = None
        else:
            codigos_filiais = filiais_da_area

        linhas = linhas_estoque(cur, cod_empresa, data_base, codigos_filiais)

        for l in linhas:

            medicao_anterior = float(l.get("medicao_anterior") or 0)
            descarregos = float(l.get("descarregos") or 0)
            vendas = float(l.get("vendas") or 0)
            medicao_atual = float(l.get("medicao_atual") or 0)

            preco_ultima_compra = float(
                l.get("preco_ultima_compra") or 0
            )

            calc = (
                medicao_anterior
                + descarregos
                - vendas
            )

            perda_sobra = medicao_atual - calc

            perda_sobra_rs = (
                perda_sobra
                * preco_ultima_compra
            )

            # sem medição do dia anterior (1ª medição do posto, recém
            # implantado): não há base pra calcular perda/sobra, zera.
            if not l.get("teve_medicao_anterior"):
                perda_sobra_rs = 0.0

            l["perda_sobra_rs"] = perda_sobra_rs

            compras = float(l.get("compras") or 0)
            estoque_transito = float(l.get("estoque_transito") or 0)
            capacidade_tanque = float(l.get("capacidade_tanque") or 0)
            media_vendas_dia = float(l.get("media_vendas_dia") or 0)

            total_litros = (
                medicao_atual
                + compras
                + estoque_transito
            )

            dias_estoque = None
            sugestao_compra = None

            if mostrar_indicadores_compra and media_vendas_dia > 0:

                dias_estoque = (
                    total_litros / media_vendas_dia
                )

                if dias_estoque < 5:

                    necessidade = (
                        (media_vendas_dia * 5)
                        - total_litros
                    )

                    espaco_disponivel = (
                        capacidade_tanque
                        - total_litros
                    )

                    if (
                        necessidade > 0
                        and espaco_disponivel >= 5000
                    ):

                        sugestao_base = (
                            math.ceil(
                                necessidade / 5000
                            ) * 5000
                        )

                        sugestao_maxima = (
                            math.floor(
                                espaco_disponivel / 5000
                            ) * 5000
                        )

                        sugestao_compra = min(
                            sugestao_base,
                            sugestao_maxima
                        )

            l["dias_estoque"] = dias_estoque
            l["sugestao_compra"] = sugestao_compra

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar estoques: {e}", "error")
        linhas = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_estoques.html",
        areas=areas,
        area_sel=area_sel,
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_sel=data_sel,
        data_anterior=data_anterior,
        linhas=linhas,
        mostrar_indicadores_compra=mostrar_indicadores_compra,
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
    )

# ---------------------------------------
# CONSULTAR VENDAS
# ---------------------------------------

@operacoes_bp.route("/vendas/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_MEDICOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def consultar_vendas():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    data_sel = (request.args.get("data") or "").strip()
    if not data_sel:
        data_sel = (hoje_br() - timedelta(days=1)).isoformat()
    data_medicao = (date.fromisoformat(data_sel) + timedelta(days=1)).isoformat()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if tipo_global == "superusuario":
            filtro_filiais_sql = ""
            params_filiais = []
        else:
            filiais_permitidas = [int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            filtro_filiais_sql = "AND f.cod_filial = ANY(%s)"
            params_filiais = [filiais_permitidas]

        sql = f"""
            WITH base AS (
                SELECT
                    f.cod_filial,
                    f.nome_filial,
                    c.cod_produto,
                    c.descricao AS produto
                FROM filiais f
                JOIN capacidade_tanques ct
                  ON ct.cod_empresa = f.cod_empresa
                 AND ct.cod_filial = f.cod_filial
                JOIN combustiveis c
                  ON c.cod_empresa = ct.cod_empresa
                 AND c.cod_produto = ct.cod_produto
                WHERE f.cod_empresa = %s
                  AND f.ativo = TRUE
                  AND COALESCE(ct.capacidade_tanque, 0) > 0
                  {filtro_filiais_sql}
            ),
            vendas AS (
                SELECT
                    cod_filial,
                    cod_produto,
                    SUM(COALESCE(quantidade_vendida, 0)) AS quantidade_vendida
                FROM medicoes
                WHERE cod_empresa = %s
                  AND data_medicao = %s
                GROUP BY cod_filial, cod_produto
            )
            SELECT
                b.cod_filial,
                b.nome_filial,
                b.cod_produto,
                b.produto,
                COALESCE(v.quantidade_vendida, 0) AS quantidade_vendida,
                0::numeric AS quantidade_vendida_sistema
            FROM base b
            LEFT JOIN vendas v
              ON v.cod_filial = b.cod_filial
             AND v.cod_produto = b.cod_produto
            ORDER BY b.cod_filial, b.cod_produto
        """

        params = [cod_empresa] + params_filiais + [cod_empresa, data_medicao]

        cur.execute(sql, params)
        linhas = cur.fetchall() or []

        # Busca vendas do sistema separadamente, sem quebrar a tela.
        try:
            cur.execute("""
                SELECT
                    cod_filial,

                    CASE
                        WHEN codigo_produto::text IN ('1', '9', '543') THEN 'C1'
                        WHEN codigo_produto::text = '2' THEN 'C2'
                        WHEN codigo_produto::text IN ('3', '7') THEN 'C3'
                        WHEN codigo_produto::text = '5' THEN 'C4'
                        WHEN codigo_produto::text IN ('4', '8', '10') THEN 'C5'
                        ELSE NULL
                    END AS cod_produto,

                    SUM(COALESCE(quantidade, 0)) AS quantidade_vendida_sistema

                FROM vendas_diarias
                WHERE cod_empresa = %s
                  AND data = %s
                GROUP BY
                    cod_filial,
                    CASE
                        WHEN codigo_produto::text IN ('1', '9', '543') THEN 'C1'
                        WHEN codigo_produto::text = '2' THEN 'C2'
                        WHEN codigo_produto::text IN ('3', '7') THEN 'C3'
                        WHEN codigo_produto::text = '5' THEN 'C4'
                        WHEN codigo_produto::text IN ('4', '8', '10') THEN 'C5'
                        ELSE NULL
                    END
            """, (cod_empresa, data_sel))

            vendas_sistema_rows = cur.fetchall() or []

            vendas_sistema = {}
            for r in vendas_sistema_rows:
                if not r["cod_produto"]:
                    continue

                chave = (
                    int(r["cod_filial"]),
                    str(r["cod_produto"]).strip()
                )
                vendas_sistema[chave] = r["quantidade_vendida_sistema"] or 0

            for l in linhas:
                chave = (
                    int(l["cod_filial"]),
                    str(l["cod_produto"]).strip()
                )
                l["quantidade_vendida_sistema"] = vendas_sistema.get(chave, 0)

        except Exception as e:
            print("Erro ao buscar vendas do sistema:", e)

            for l in linhas:
                l["quantidade_vendida_sistema"] = 0

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar vendas: {e}", "error")
        linhas = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_vendas.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_sel=data_sel,
        linhas=linhas,
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
    )

# ---------------------------------------
# CONSULTAR EMPRÉSTIMOS
# ---------------------------------------

@operacoes_bp.route("/emprestimos/consultar")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_EMPRESTIMOS",
    redirecionar_para="operacoes.menu_emprestimos",
)
def consultar_emprestimos():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    hoje = hoje_br()

    ano_sel_txt = (request.args.get("ano") or "").strip()
    mes_sel_txt = (request.args.get("mes") or "").strip()

    ano_sel = int(ano_sel_txt) if ano_sel_txt.isdigit() else hoje.year
    mes_sel = int(mes_sel_txt) if mes_sel_txt.isdigit() else hoje.month

    if mes_sel < 1 or mes_sel > 12:
        mes_sel = hoje.month
    if ano_sel < 2000 or ano_sel > 2100:
        ano_sel = hoje.year

    mes_ini = date(ano_sel, mes_sel, 1)

    if mes_sel == 12:
        mes_fim = date(ano_sel + 1, 1, 1)
    else:
        mes_fim = date(ano_sel, mes_sel + 1, 1)

    # Período por datas (de/ate), escolhido nos campos abaixo do mês/ano. Só
    # vale com periodo=1: os campos vêm sempre preenchidos com o mês, e sem a
    # marca qualquer troca de filtro viraria período sem o usuário pedir.
    # Mexer no mês/ano ou nas setas volta ao mês. Datas invertidas são
    # trocadas; teto de 400 dias.
    periodo_de = periodo_ate = None
    if request.args.get("periodo") == "1":
        try:
            periodo_de = date.fromisoformat((request.args.get("de") or "").strip())
            periodo_ate = date.fromisoformat((request.args.get("ate") or "").strip())
        except ValueError:
            periodo_de = periodo_ate = None
        if periodo_de and periodo_ate:
            if periodo_de > periodo_ate:
                periodo_de, periodo_ate = periodo_ate, periodo_de
            if (periodo_ate - periodo_de).days > 400:
                periodo_ate = periodo_de + timedelta(days=400)

    periodo_ativo = bool(periodo_de and periodo_ate)

    if periodo_ativo:
        data_ini = periodo_de
        data_fim = periodo_ate + timedelta(days=1)
    else:
        data_ini, data_fim = mes_ini, mes_fim

    filial_sel_txt = (request.args.get("cod_filial") or "").strip()
    filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

    # Setas ← →: mês a mês (o ano acompanha na virada), mantendo a filial e
    # saindo do período por datas.
    def _url_mes(ano, mes):
        args = {"ano": ano, "mes": mes}
        if filial_sel is not None:
            args["cod_filial"] = filial_sel
        return url_for("operacoes.consultar_emprestimos", **args)

    ant_ano, ant_mes = (ano_sel - 1, 12) if mes_sel == 1 else (ano_sel, mes_sel - 1)
    prox_ano, prox_mes = (ano_sel + 1, 1) if mes_sel == 12 else (ano_sel, mes_sel + 1)
    url_anterior = _url_mes(ant_ano, ant_mes)
    url_proximo = _url_mes(prox_ano, prox_mes)
    url_limpar_periodo = _url_mes(ano_sel, mes_sel)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    linhas = []
    filiais = []
    anos_opcoes = []

    try:
        cur.execute("""
            SELECT MIN(EXTRACT(YEAR FROM data_descarrego))::int AS primeiro
            FROM descarregos_combustiveis
            WHERE cod_empresa = %s
        """, (cod_empresa,))
        primeiro_ano = (cur.fetchone() or {}).get("primeiro") or hoje.year
        anos_opcoes = sorted(set(range(primeiro_ano, hoje.year + 1)) | {ano_sel})

        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        if filial_sel is not None and tipo_global != "superusuario" and filial_sel not in codigos_filiais:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_emprestimos"))

        filtros = [
            "d.cod_empresa = %s",
            "d.data_descarrego >= %s",
            "d.data_descarrego < %s",
            # ponta de saída diferente da ponta de chegada — é isso que
            # caracteriza o empréstimo, e a ponta pode ser uma coligada
            "(cc.cod_filial IS DISTINCT FROM d.cod_filial_descarga"
            " OR cc.id_coligada IS DISTINCT FROM d.id_coligada)",
            # descarrego para venda extra baixa a compra, mas não é empréstimo
            "d.id_venda_extra IS NULL",
        ]

        params = [cod_empresa, data_ini, data_fim]

        if filial_sel is not None:
            filtros.append("(cc.cod_filial = %s OR d.cod_filial_descarga = %s)")
            params.extend([filial_sel, filial_sel])
        elif tipo_global != "superusuario":
            filtros.append("(cc.cod_filial = ANY(%s) OR d.cod_filial_descarga = ANY(%s))")
            params.extend([codigos_filiais, codigos_filiais])

        where_sql = " AND ".join(filtros)

        cur.execute(f"""
            SELECT
                d.id_descarrego,
                d.data_descarrego,
                d.cod_produto,
                c.descricao AS produto,

                cc.cod_filial AS cod_filial_emprestou,
                fe.nome_filial AS nome_filial_emprestou,
                cc.id_coligada AS id_coligada_emprestou,

                CASE
                    WHEN cc.id_coligada IS NOT NULL
                        THEN 'Coligada: ' || COALESCE(cgc.nome_fantasia, cgc.nome)
                    ELSE cc.cod_filial || ' - ' || COALESCE(fe.nome_filial, '')
                END AS nome_emprestou,

                d.cod_filial_descarga AS cod_filial_recebeu,
                fr.nome_filial AS nome_filial_recebeu,
                d.id_coligada AS id_coligada_recebeu,

                CASE
                    WHEN d.id_coligada IS NOT NULL
                        THEN 'Coligada: ' || COALESCE(cgd.nome_fantasia, cgd.nome)
                    ELSE d.cod_filial_descarga || ' - ' || COALESCE(fr.nome_filial, '')
                END AS nome_recebeu,

                d.quantidade_descarregada AS quantidade,

                COALESCE(cc.preco_unitario, 0) AS preco_unitario,

                COALESCE(d.quantidade_descarregada, 0) * COALESCE(cc.preco_unitario, 0) AS valor

            FROM descarregos_combustiveis d

            JOIN compras_combustiveis cc
              ON cc.cod_empresa = d.cod_empresa
             AND cc.id_compra = d.id_compra

            LEFT JOIN filiais fe
              ON fe.cod_empresa = cc.cod_empresa
             AND fe.cod_filial = cc.cod_filial

            LEFT JOIN filiais fr
              ON fr.cod_empresa = d.cod_empresa
             AND fr.cod_filial = d.cod_filial_descarga

            LEFT JOIN operacoes_coligadas cgc
              ON cgc.id_coligada = cc.id_coligada

            LEFT JOIN operacoes_coligadas cgd
              ON cgd.id_coligada = d.id_coligada

            LEFT JOIN combustiveis c
              ON c.cod_empresa = d.cod_empresa
             AND c.cod_produto = d.cod_produto

            WHERE {where_sql}

            ORDER BY
                d.data_descarrego,
                cc.cod_filial NULLS LAST,
                d.cod_filial_descarga NULLS LAST,
                d.cod_produto
        """, params)

        linhas = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar empréstimos: {e}", "error")
        linhas = []
        filiais = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_emprestimos.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        ano_sel=ano_sel,
        mes_sel=mes_sel,
        anos_opcoes=anos_opcoes or [ano_sel],
        filial_sel=filial_sel,
        filiais=filiais,
        linhas=linhas,
        periodo_ativo=periodo_ativo,
        campo_de=(periodo_de if periodo_ativo else mes_ini),
        campo_ate=(periodo_ate if periodo_ativo else mes_fim - timedelta(days=1)),
        url_anterior=url_anterior,
        url_proximo=url_proximo,
        url_limpar_periodo=url_limpar_periodo,
        url_voltar=url_for("operacoes.menu_emprestimos"),
        texto_voltar="← Voltar",
    )

# ---------------------------------------
# CONSULTAR SALDO DE EMPRÉSTIMOS
# ---------------------------------------

@operacoes_bp.route("/emprestimos/saldo")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_SALDO_EMPRESTIMOS",
    redirecionar_para="operacoes.menu_emprestimos",
)
def consultar_saldo_emprestimos():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    filial_sel_txt = (request.args.get("cod_filial") or "").strip()
    filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    linhas = []
    filiais = []

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas))
            filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        if filial_sel is not None and tipo_global != "superusuario" and filial_sel not in codigos_filiais:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_saldo_emprestimos"))

        filtros = [
            "d.cod_empresa = %s",
            # ponta de saída diferente da ponta de chegada — e a ponta pode
            # ser uma coligada, que não tem cod_filial
            "(cc.cod_filial IS DISTINCT FROM d.cod_filial_descarga"
            " OR cc.id_coligada IS DISTINCT FROM d.id_coligada)",
            # descarrego para venda extra baixa a compra, mas não é empréstimo
            "d.id_venda_extra IS NULL",
        ]

        params = [cod_empresa]

        if filial_sel is not None:
            filtros.append("(cc.cod_filial = %s OR d.cod_filial_descarga = %s)")
            params.extend([filial_sel, filial_sel])
        elif tipo_global != "superusuario":
            filtros.append("(cc.cod_filial = ANY(%s) OR d.cod_filial_descarga = ANY(%s))")
            params.extend([codigos_filiais, codigos_filiais])

        where_sql = " AND ".join(filtros)

        # A ponta é identificada por uma chave de texto — 'F:<filial>' para
        # filial nossa, 'C:<coligada>' para coligada. Sem isso o par teria de
        # ser (inteiro, inteiro) e não caberia a coligada.
        cur.execute(f"""
            WITH movimentos AS (
                SELECT
                    CASE
                        WHEN cc.id_coligada IS NOT NULL THEN 'C:' || cc.id_coligada
                        ELSE 'F:' || cc.cod_filial
                    END AS parte_credora,

                    CASE
                        WHEN cc.id_coligada IS NOT NULL
                            THEN 'Coligada: ' || COALESCE(cgc.nome_fantasia, cgc.nome)
                        ELSE cc.cod_filial || ' - ' || COALESCE(fe.nome_filial, '')
                    END AS nome_credora,

                    CASE
                        WHEN d.id_coligada IS NOT NULL THEN 'C:' || d.id_coligada
                        ELSE 'F:' || d.cod_filial_descarga
                    END AS parte_devedora,

                    CASE
                        WHEN d.id_coligada IS NOT NULL
                            THEN 'Coligada: ' || COALESCE(cgd.nome_fantasia, cgd.nome)
                        ELSE d.cod_filial_descarga || ' - ' || COALESCE(fr.nome_filial, '')
                    END AS nome_devedora,

                    d.cod_produto,
                    c.descricao AS produto,
                    COALESCE(d.quantidade_descarregada, 0) AS quantidade,
                    COALESCE(d.quantidade_descarregada, 0) * COALESCE(cc.preco_unitario, 0) AS valor

                FROM descarregos_combustiveis d

                JOIN compras_combustiveis cc
                  ON cc.cod_empresa = d.cod_empresa
                 AND cc.id_compra = d.id_compra

                LEFT JOIN filiais fe
                  ON fe.cod_empresa = cc.cod_empresa
                 AND fe.cod_filial = cc.cod_filial

                LEFT JOIN filiais fr
                  ON fr.cod_empresa = d.cod_empresa
                 AND fr.cod_filial = d.cod_filial_descarga

                LEFT JOIN operacoes_coligadas cgc
                  ON cgc.id_coligada = cc.id_coligada

                LEFT JOIN operacoes_coligadas cgd
                  ON cgd.id_coligada = d.id_coligada

                LEFT JOIN combustiveis c
                  ON c.cod_empresa = d.cod_empresa
                 AND c.cod_produto = d.cod_produto

                WHERE {where_sql}
            ),

            nomes AS (
                SELECT DISTINCT parte_credora AS parte, nome_credora AS nome FROM movimentos
                UNION
                SELECT DISTINCT parte_devedora, nome_devedora FROM movimentos
            ),

            saldos AS (
                SELECT
                    LEAST(parte_credora, parte_devedora) AS parte_a,
                    GREATEST(parte_credora, parte_devedora) AS parte_b,
                    cod_produto,
                    produto,

                    SUM(
                        CASE
                            WHEN parte_devedora = LEAST(parte_credora, parte_devedora)
                                THEN quantidade
                            ELSE quantidade * -1
                        END
                    ) AS saldo_quantidade,

                    SUM(
                        CASE
                            WHEN parte_devedora = LEAST(parte_credora, parte_devedora)
                                THEN valor
                            ELSE valor * -1
                        END
                    ) AS saldo_valor

                FROM movimentos
                GROUP BY
                    LEAST(parte_credora, parte_devedora),
                    GREATEST(parte_credora, parte_devedora),
                    cod_produto,
                    produto
            )

            SELECT
                CASE WHEN s.saldo_quantidade > 0 THEN n_a.nome ELSE n_b.nome END AS nome_devedora,
                CASE WHEN s.saldo_quantidade > 0 THEN n_b.nome ELSE n_a.nome END AS nome_credora,

                CASE WHEN s.saldo_quantidade > 0 THEN s.parte_a ELSE s.parte_b END AS parte_devedora,
                CASE WHEN s.saldo_quantidade > 0 THEN s.parte_b ELSE s.parte_a END AS parte_credora,

                s.cod_produto,
                s.produto,
                ABS(s.saldo_quantidade) AS quantidade,
                CASE
                    WHEN ABS(s.saldo_quantidade) > 0
                    THEN ABS(s.saldo_valor) / ABS(s.saldo_quantidade)
                    ELSE 0
                END AS preco_medio,
                ABS(s.saldo_valor) AS valor

            FROM saldos s

            LEFT JOIN nomes n_a ON n_a.parte = s.parte_a
            LEFT JOIN nomes n_b ON n_b.parte = s.parte_b

            WHERE ABS(s.saldo_quantidade) > 0.0001

            ORDER BY
                nome_devedora,
                nome_credora,
                s.cod_produto
        """, params)

        linhas = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar saldo de empréstimos: {e}", "error")
        linhas = []
        filiais = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_saldo_emprestimos.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filial_sel=filial_sel,
        filiais=filiais,
        linhas=linhas,
        url_voltar=url_for("operacoes.menu_emprestimos"),
        texto_voltar="← Voltar",
    )

# --------------------------------
# CONSULTAR PERDAS E SOBRAS
# --------------------------------

# Primeiro nível de Perdas e Sobras (26/12/2026). Sem permissão própria: abre
# com a de qualquer opção de dentro, então quem já consultava continua entrando.
@operacoes_bp.route("/perdas-sobras/menu")
def menu_perdas_sobras():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode_consultar = _pode_afericoes("CONSULTAR_PERDAS_SOBRAS")
    pode_auditar = _pode_afericoes("AUDITAR_DESCARREGOS")
    pode_auditar_medicoes = _pode_afericoes("AUDITAR_MEDICOES")
    if not (pode_consultar or pode_auditar or pode_auditar_medicoes):
        flash("Você não tem acesso a Perdas e Sobras.", "error")
        return redirect(url_for("operacoes.menu_operacoes"))

    return render_template(
        "menu_perdas_sobras.html",
        pode_consultar=pode_consultar,
        pode_auditar=pode_auditar,
        pode_auditar_medicoes=pode_auditar_medicoes,
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
    )


SITUACOES_AUDITORIA = {
    "DIFERENCA": "Quantidade diferente",
    "SEM_OPERACOES": "Operações não lançou",
    "SEM_GERENTE": "Gerente não informou",
    "IGUAL": "Igual",
}
MESES_AUDITORIA = ("Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho",
                   "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro")


# Descarrego informado pelo gerente na medição × lançado por Operações.
# A conta está em services/auditoria_descarregos_service.py. Nada gravado.
@operacoes_bp.route("/perdas-sobras/auditar-descarregos")
@permissao_obrigatoria(
    "OPERACOES",
    "AUDITAR_DESCARREGOS",
    redirecionar_para="operacoes.menu_perdas_sobras",
)
def auditar_descarregos():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    superusuario = str(session.get("tipo_global") or "").strip().lower() == "superusuario"
    hoje = hoje_br()

    ano = request.args.get("ano", type=int) or hoje.year
    mes = request.args.get("mes", type=int) or hoje.month
    if not (2000 <= ano <= hoje.year and 1 <= mes <= 12) or (ano, mes) > (hoje.year, hoje.month):
        ano, mes = hoje.year, hoje.month

    # O descarrego de hoje só é informado na medição de amanhã.
    ontem = hoje - timedelta(days=1)
    inicio_mes = date(ano, mes, 1)
    fim_mes = date(ano, mes, monthrange(ano, mes)[1])
    de, ate = inicio_mes, max(inicio_mes, min(fim_mes, ontem))

    # As datas só valem com periodo=1 (o usuário mexeu nelas); sem isso são só
    # a sugestão do mês escolhido.
    periodo_ativo = False
    if request.args.get("periodo") == "1":
        try:
            d1 = date.fromisoformat(request.args.get("de") or "")
            d2 = date.fromisoformat(request.args.get("ate") or "")
        except ValueError:
            flash("Informe a data inicial e a data final.", "error")
        else:
            d1, d2 = min(d1, d2), max(d1, d2)
            de, ate = min(d1, ontem), min(d2, ontem)
            if (ate - de).days > 400:
                de = ate - timedelta(days=400)
                flash("O período vai até 400 dias; a data inicial foi ajustada.", "error")
            periodo_ativo = True

    exibicao = "resumo" if request.args.get("exibicao") == "resumo" else "todos"
    # o formulário manda um "0" escondido antes do checkbox; vale o último
    so_dif = (request.args.getlist("so_dif") or ["1"])[-1] == "1"
    # quem deixou de informar: um ou outro, nunca os dois
    falta = request.args.get("falta") or ""
    situacao_falta = {"gerente": "SEM_GERENTE", "operacoes": "SEM_OPERACOES"}.get(falta)
    if not situacao_falta:
        falta = ""

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT cod_filial, nome_filial FROM filiais
             WHERE cod_empresa = %s AND ativo = TRUE
             ORDER BY cod_filial
        """, (cod_empresa,))
        filiais = cur.fetchall()
        if not superusuario:
            permitidas = {int(x) for x in usuario_filiais_ativas(session["id_usuario"], cod_empresa)}
            filiais = [f for f in filiais if int(f["cod_filial"]) in permitidas]
        codigos = [int(f["cod_filial"]) for f in filiais]

        filial_sel = request.args.get("cod_filial", type=int)
        if filial_sel not in codigos:
            filial_sel = None

        linhas = comparar_descarregos(
            cur, cod_empresa, [filial_sel] if filial_sel is not None else codigos, de, ate,
            visiveis=None if superusuario else set(codigos))

        cur.execute("""
            SELECT EXTRACT(YEAR FROM MIN(data_descarrego))::int AS ano
              FROM descarregos_combustiveis WHERE cod_empresa = %s
        """, (cod_empresa,))
        primeiro_ano = cur.fetchone()["ano"] or hoje.year
    finally:
        cur.close()
        conn.close()

    if situacao_falta:
        linhas = [l for l in linhas if l["situacao"] == situacao_falta]

    # No resumo os totais são de todos os descarregos do posto; o filtro só
    # tira da lista a filial sem nenhuma diferença.
    if exibicao == "resumo":
        grupos = agrupar_por_filial(linhas)
        if so_dif:
            grupos = [g for g in grupos if any(l["situacao"] != "IGUAL" for l in g["linhas"])]
    else:
        if so_dif:
            linhas = [l for l in linhas if l["situacao"] != "IGUAL"]
        grupos = agrupar_por_filial(linhas)

    def url_com(**troca):
        args = dict(ano=ano, mes=mes, cod_filial=filial_sel, exibicao=exibicao,
                    so_dif=1 if so_dif else 0, falta=falta or None)
        if periodo_ativo:
            args.update(periodo=1, de=de.isoformat(), ate=ate.isoformat())
        args.update(troca)
        return url_for("operacoes.auditar_descarregos", **args)

    def url_mes(d):
        return url_com(ano=d.year, mes=d.month, periodo=None, de=None, ate=None)

    def url_dias(n):
        return url_com(periodo=1, de=(de + timedelta(days=n)).isoformat(),
                       ate=(ate + timedelta(days=n)).isoformat())

    seguinte = fim_mes + timedelta(days=1)

    return render_template(
        "auditar_descarregos.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano, mes=mes, de=de, ate=ate, ontem=ontem, periodo_ativo=periodo_ativo,
        meses=MESES_AUDITORIA,
        anos=list(range(min(primeiro_ano, ano), hoje.year + 1)),
        filiais=filiais, filial_sel=filial_sel,
        exibicao=exibicao, so_dif=so_dif, falta=falta,
        grupos=grupos,
        total=somar_auditoria([l for g in grupos for l in g["linhas"]]),
        situacoes=SITUACOES_AUDITORIA,
        url_anterior=url_mes(inicio_mes - timedelta(days=1)),
        url_seguinte=url_mes(seguinte) if seguinte <= hoje else None,
        url_mes=url_mes(inicio_mes),
        url_dia_antes=url_dias(-1),
        url_dia_depois=url_dias(1) if ate < ontem else None,
        url_filial=lambda f: url_com(cod_filial=f, exibicao="todos"),
        url_voltar=url_for("operacoes.menu_perdas_sobras"),
        texto_voltar="← Voltar",
    )


SITUACOES_MEDICAO = {
    "ERRADA": "Errada",
    "SUSPEITA": "Suspeita",
    "DIFERENCA_REAL": "Certa, mas há diferença",
    "SEM_CONFERENCIA": "Sem como conferir",
    "NAO_MEDIDA": "Não medida",
    "CERTA": "Certa",
}


# Diz, tanque a tanque, se a medição do dia está errada. As regras estão em
# services/auditoria_medicoes_service.py. Nada gravado.
@operacoes_bp.route("/perdas-sobras/auditar-medicoes")
@permissao_obrigatoria(
    "OPERACOES",
    "AUDITAR_MEDICOES",
    redirecionar_para="operacoes.menu_perdas_sobras",
)
def auditar_medicoes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    superusuario = str(session.get("tipo_global") or "").strip().lower() == "superusuario"
    hoje = hoje_br()
    # Abre em ontem: a medição só é conferida depois que as vendas sobem.
    try:
        dia = date.fromisoformat(request.args.get("data") or "")
    except ValueError:
        dia = hoje - timedelta(days=1)
    if not (2000 <= dia.year and dia <= hoje):
        dia = hoje - timedelta(days=1)
    # o formulário manda um "0" escondido antes do checkbox; vale o último
    so_atencao = (request.args.getlist("so_atencao") or ["1"])[-1] == "1"

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("SELECT cod_filial FROM filiais WHERE cod_empresa = %s AND ativo = TRUE", (cod_empresa,))
        codigos = {int(f["cod_filial"]) for f in cur.fetchall()}
        if not superusuario:
            codigos &= {int(x) for x in usuario_filiais_ativas(session["id_usuario"], cod_empresa)}
        linhas = auditar_medicoes_do_dia(cur, cod_empresa, sorted(codigos), dia)
    finally:
        cur.close()
        conn.close()

    contagem = {s: sum(l["situacao"] == s for l in linhas) for s in SITUACOES_MEDICAO}
    total = len(linhas)
    sem_vendas = sorted({(l["cod_filial"], l["nome_filial"]) for l in linhas if l["sem_vendas"]})
    # a certa com explicação aponta venda, descarrego ou véspera a corrigir
    if so_atencao:
        linhas = [l for l in linhas if l["situacao"] != "CERTA" or l["explicacao"]]
        # as filiais sem vendas já estão no aviso do topo
        linhas = [l for l in linhas if not (l["sem_vendas"] and l["situacao"] == "SEM_CONFERENCIA")]
    grupos = []
    for l in linhas:
        if not grupos or grupos[-1]["cod_filial"] != l["cod_filial"]:
            grupos.append({"cod_filial": l["cod_filial"], "nome_filial": l["nome_filial"], "linhas": []})
        grupos[-1]["linhas"].append(l)

    def url_dia(d):
        return url_for("operacoes.auditar_medicoes", data=d.isoformat(), so_atencao=1 if so_atencao else 0)

    return render_template(
        "auditar_medicoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        dia=dia, hoje=hoje, vespera=dia - timedelta(days=1),
        dia_semana=("Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira",
                    "Sexta-feira", "Sábado", "Domingo")[dia.weekday()],
        so_atencao=so_atencao, grupos=grupos, sem_vendas=sem_vendas, contagem=contagem, total=total,
        situacoes=SITUACOES_MEDICAO,
        url_anterior=url_dia(dia - timedelta(days=1)),
        url_seguinte=url_dia(dia + timedelta(days=1)) if dia < hoje else None,
        url_voltar=url_for("operacoes.menu_perdas_sobras"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/estoques/perdas-sobras")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_PERDAS_SOBRAS",
    redirecionar_para="operacoes.menu_operacoes",
)
def consultar_perdas_sobras():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    hoje = hoje_br()

    vis = (request.args.get("vis") or "mes").strip().lower()
    if vis not in ("mes", "ano"):
        vis = "mes"

    # Exibição: "grade" (filial × dia/mês) ou "blocos" (Perdas e Sobras, só o
    # saldo de cada filial × produto, do maior para o menor, com mapa de calor).
    exibicao = (request.args.get("exibicao") or "grade").strip().lower()
    if exibicao not in ("grade", "blocos"):
        exibicao = "grade"

    sel_mes = (request.args.get("sel_mes") or "").strip()
    sel_ano = (request.args.get("sel_ano") or "").strip()

    # compatibilidade com parâmetro antigo mes_ref
    mes_ref = (request.args.get("mes_ref") or "").strip()

    if sel_mes and sel_ano:
        mes = int(sel_mes)
        ano = int(sel_ano)
    elif mes_ref:
        ano, mes = map(int, mes_ref.split("-"))
    else:
        ano = hoje.year
        mes = hoje.month

    # "Incluir hoje" vem marcado por padrão (pedido do cliente, 22/12/2026);
    # desmarcado, a tela para em ontem. O formulário manda sempre um "0"
    # escondido antes do checkbox, então vale o último valor.
    _incluir_vals = request.args.getlist("incluir_hoje")
    incluir_hoje = not _incluir_vals or _incluir_vals[-1].strip() == "1"
    limite_dia = hoje if incluir_hoje else hoje - timedelta(days=1)

    # Deslocamento: a medicao registrada num dia se refere ao dia anterior,
    # entao o mes "condizente" comecaria no dia 2 e terminaria no dia 1 do mes
    # seguinte. Desde 21/12/2026 o padrão é o dia 1 (mês cheio, pedido do
    # cliente); o dia de início continua escolhido na tela; o teto é o próprio
    # tamanho do mês selecionado (28 a 31).
    max_dia_inicio = monthrange(ano, mes)[1]
    dia_inicio = 1
    _dia_arg = (request.args.get("dia_inicio") or "").strip()
    if _dia_arg.isdigit():
        dia_inicio = min(max(int(_dia_arg), 1), max_dia_inicio)
    else:
        # compatibilidade com o checkbox antigo (desloc=0/1)
        _desloc_vals = request.args.getlist("desloc")
        if _desloc_vals and _desloc_vals[-1].strip() == "0":
            dia_inicio = 1
    desloc = dia_inicio > 1

    # Período por datas (só na visão mês): as datas nascem preenchidas com o
    # mês escolhido (já com o "a partir do dia") e, quando o usuário mexe
    # nelas, `periodo=1` faz valerem por cima do mês — dá para emendar meses
    # (ex.: 03/11 a 31/12). Sem `periodo=1` as datas da URL são ignoradas,
    # senão qualquer troca de filtro viraria período sem pedir.
    MAX_DIAS_PERIODO = 400
    periodo_ativo = False
    periodo_de = periodo_ate = None
    if vis == "mes" and (request.args.get("periodo") or "").strip() == "1":
        try:
            periodo_de = datetime.strptime((request.args.get("de") or "").strip(), "%Y-%m-%d").date()
            periodo_ate = datetime.strptime((request.args.get("ate") or "").strip(), "%Y-%m-%d").date()
        except ValueError:
            periodo_de = periodo_ate = None
            flash("Período inválido: informe a data inicial e a final.", "error")
        if periodo_de and periodo_ate:
            if periodo_de > periodo_ate:
                periodo_de, periodo_ate = periodo_ate, periodo_de
            if (periodo_ate - periodo_de).days + 1 > MAX_DIAS_PERIODO:
                flash(f"Período limitado a {MAX_DIAS_PERIODO} dias.", "error")
                periodo_ate = periodo_de + timedelta(days=MAX_DIAS_PERIODO - 1)
            periodo_ativo = True

    # Filtro por saldo (foco só nas perdas/sobras significativas): tipo
    # (todos/positivos/negativos) + limites digitados como o usuário pensa
    # neles — limite_positivo=100 mostra saldo > 100, limite_negativo=-100
    # mostra saldo < -100 (mais negativo que -100, já que o número é negativo).
    filtro_tipo = (request.args.get("filtro_tipo") or "todos").strip().lower()
    if filtro_tipo not in ("todos", "positivos", "negativos"):
        filtro_tipo = "todos"

    def _parse_limite(nome_arg):
        bruto = (request.args.get(nome_arg) or "").strip().replace(",", ".")
        if not bruto:
            return None
        try:
            return float(bruto)
        except ValueError:
            return None

    limite_positivo = _parse_limite("limite_positivo")
    limite_negativo = _parse_limite("limite_negativo")

    def _linha_passa_filtro(saldo):
        if filtro_tipo == "positivos":
            limite = limite_positivo if limite_positivo is not None else 0
            return saldo > limite
        if filtro_tipo == "negativos":
            limite = limite_negativo if limite_negativo is not None else 0
            return saldo < limite
        # todos: sem limite nenhum preenchido, mostra tudo; com algum limite,
        # mostra só o que passa de um dos dois (esconde o "ruído" no meio)
        if limite_positivo is None and limite_negativo is None:
            return True
        ok_positivo = limite_positivo is not None and saldo > limite_positivo
        ok_negativo = limite_negativo is not None and saldo < limite_negativo
        return ok_positivo or ok_negativo

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    filiais_disponiveis = []
    mostrar_filtro_filiais = False
    filiais_selecionadas = set()

    try:
        FILIAIS_ELEGIVEIS_SQL = """
            SELECT DISTINCT f.cod_filial, f.nome_filial
            FROM filiais f
            JOIN capacidade_tanques ct
              ON ct.cod_empresa = f.cod_empresa
             AND ct.cod_filial = f.cod_filial
            WHERE f.cod_empresa = %s
              AND f.ativo = TRUE
              AND COALESCE(ct.capacidade_tanque, 0) > 0
        """

        if tipo_global == "superusuario":
            cur.execute(FILIAIS_ELEGIVEIS_SQL + " ORDER BY f.cod_filial", [cod_empresa])
            filiais_disponiveis = cur.fetchall()
            filiais_permitidas_set = {int(f["cod_filial"]) for f in filiais_disponiveis}
        else:
            filiais_permitidas_lista = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas_lista:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_operacoes"))

            cur.execute(
                FILIAIS_ELEGIVEIS_SQL + " AND f.cod_filial = ANY(%s) ORDER BY f.cod_filial",
                [cod_empresa, filiais_permitidas_lista],
            )
            filiais_disponiveis = cur.fetchall()
            filiais_permitidas_set = set(filiais_permitidas_lista)

        # com apenas uma filial permitida o seletor não faz sentido: o usuário
        # já so acessa aquela filial, então o filtro fica oculto e implícito
        mostrar_filtro_filiais = len(filiais_disponiveis) > 1

        sel_filial_args = request.args.getlist("sel_filial")
        flt_submetido = request.args.get("flt") == "1"

        if mostrar_filtro_filiais and flt_submetido:
            filiais_selecionadas = {
                int(x) for x in sel_filial_args if x.strip().lstrip("-").isdigit()
            } & filiais_permitidas_set
        else:
            filiais_selecionadas = set(filiais_permitidas_set)

        filtro_filiais_sql = "AND f.cod_filial = ANY(%s)"
        params_filiais = [sorted(filiais_selecionadas) if filiais_selecionadas else [-1]]

        BASE_CTE = f"""
            base AS (
                SELECT
                    f.cod_filial,
                    f.nome_filial,
                    c.cod_produto,
                    c.descricao AS produto
                FROM filiais f
                JOIN capacidade_tanques ct
                  ON ct.cod_empresa = f.cod_empresa
                 AND ct.cod_filial = f.cod_filial
                JOIN combustiveis c
                  ON c.cod_empresa = ct.cod_empresa
                 AND c.cod_produto = ct.cod_produto
                WHERE f.cod_empresa = %s
                  AND f.ativo = TRUE
                  AND COALESCE(ct.capacidade_tanque, 0) > 0
                  {filtro_filiais_sql}
            )"""

        VENDAS_CTE = """
            vendas AS (
                SELECT
                    cod_filial,
                    data,
                    CASE
                        WHEN POSITION('S10' IN txt) > 0 THEN 'C5'
                        WHEN POSITION('S500' IN txt) > 0 THEN 'C4'
                        WHEN POSITION('ADIT' IN txt) > 0 THEN 'C2'
                        WHEN POSITION('ETAN' IN txt) > 0 THEN 'C3'
                        WHEN POSITION('PODIUM' IN txt) > 0 THEN 'C6'
                        WHEN POSITION('GASOL' IN txt) > 0 THEN 'C1'
                        ELSE NULL
                    END AS cod_produto,
                    SUM(COALESCE(quantidade, 0)) AS vendas
                FROM (
                    SELECT
                        cod_filial,
                        data,
                        quantidade,
                        REGEXP_REPLACE(
                            UPPER(COALESCE(descricao, '')),
                            '[^A-Z0-9]',
                            '',
                            'g'
                        ) AS txt
                    FROM vendas_diarias
                    WHERE cod_empresa = %s
                      AND data >= %s
                      AND data < %s
                ) vd
                GROUP BY cod_filial, data,
                    CASE
                        WHEN POSITION('S10' IN txt) > 0 THEN 'C5'
                        WHEN POSITION('S500' IN txt) > 0 THEN 'C4'
                        WHEN POSITION('ADIT' IN txt) > 0 THEN 'C2'
                        WHEN POSITION('ETAN' IN txt) > 0 THEN 'C3'
                        WHEN POSITION('PODIUM' IN txt) > 0 THEN 'C6'
                        WHEN POSITION('GASOL' IN txt) > 0 THEN 'C1'
                        ELSE NULL
                    END
            )"""

        DESCARREGOS_CTE = """
            descarregos AS (
                -- descarrego para venda extra entra no posto DA VENDA: a
                -- venda já sai do tanque dele (ver services/estoques_service.py)
                SELECT
                    COALESCE(d.cod_filial_descarga, ve.cod_filial) AS cod_filial,
                    d.cod_produto,
                    d.data_descarrego,
                    SUM(COALESCE(d.quantidade_descarregada, 0)) AS descarregos
                FROM descarregos_combustiveis d
                LEFT JOIN vendas_diarias ve ON ve.id = d.id_venda_extra
                WHERE d.cod_empresa = %s
                  AND (d.cod_filial_descarga IS NOT NULL OR d.id_venda_extra IS NOT NULL)
                  AND d.data_descarrego >= %s
                  AND d.data_descarrego < %s
                GROUP BY 1, d.cod_produto, d.data_descarrego
            )"""

        if vis == "mes":
            prim_mes = date(ano, mes, 1)
            prox_mes = date(ano + 1, 1, 1) if mes == 12 else date(ano, mes + 1, 1)

            data_ini = prim_mes + timedelta(days=dia_inicio - 1)
            data_fim = prox_mes + timedelta(days=dia_inicio - 1)
            if periodo_ativo:
                data_ini = periodo_de
                data_fim = periodo_ate + timedelta(days=1)

            if data_ini <= limite_dia < data_fim:
                data_fim_consulta = limite_dia + timedelta(days=1)
            else:
                data_fim_consulta = data_fim

            # ordem das colunas em ordem de data (com deslocamento, o dia 1 do
            # mes seguinte vem por ultimo)
            # A coluna é a DATA, não o dia do mês: o período pode cruzar
            # meses e o dia 5 de novembro não pode somar com o 5 de dezembro.
            ordem_colunas = []
            d_cursor = data_ini
            while d_cursor < data_fim_consulta:
                ordem_colunas.append(d_cursor)
                d_cursor += timedelta(days=1)

            ultimo_dia = (data_fim_consulta - timedelta(days=1)).day

            sql = f"""
                WITH datas AS (
                    SELECT generate_series(%s::date, %s::date, interval '1 day')::date AS data_base
                ),
                {BASE_CTE},
                {VENDAS_CTE},
                {DESCARREGOS_CTE}

                SELECT
                    b.cod_filial,
                    b.nome_filial,
                    b.cod_produto,
                    b.produto,
                    d.data_base AS dia,
                    CASE
                        WHEN d.data_base >= '2026-05-01' AND d.data_base <= '2026-06-01' THEN 0
                        -- sem medição do dia anterior (1ª medição do posto, recém
                        -- implantado): não há base pra calcular perda/sobra, zera.
                        WHEN ma.quantidade_medida IS NULL THEN 0
                        -- sem medição do próprio dia: tanque não medido não é tanque vazio.
                        WHEN mat.quantidade_medida IS NULL THEN 0
                        ELSE COALESCE(mat.quantidade_medida, 0)
                             - (
                                 COALESCE(ma.quantidade_medida, 0)
                                 + COALESCE(ds.descarregos, 0)
                                 - COALESCE(v.vendas, 0)
                             )
                    END AS perda_sobra,
                    (mat.quantidade_medida IS NOT NULL OR ma.quantidade_medida IS NOT NULL) AS tem_medicao

                FROM base b
                CROSS JOIN datas d

                LEFT JOIN medicoes ma
                  ON ma.cod_empresa = %s
                 AND ma.cod_filial = b.cod_filial
                 AND ma.cod_produto = b.cod_produto
                 AND ma.data_medicao = d.data_base - interval '1 day'

                LEFT JOIN vendas v
                  ON v.cod_filial = b.cod_filial
                 AND v.cod_produto = b.cod_produto
                 AND v.data = d.data_base - interval '1 day'

                LEFT JOIN descarregos ds
                  ON ds.cod_filial = b.cod_filial
                 AND ds.cod_produto = b.cod_produto
                 AND ds.data_descarrego = d.data_base - interval '1 day'

                LEFT JOIN medicoes mat
                  ON mat.cod_empresa = %s
                 AND mat.cod_filial = b.cod_filial
                 AND mat.cod_produto = b.cod_produto
                 AND mat.data_medicao = d.data_base

                ORDER BY b.cod_filial, b.cod_produto, dia
            """

            params = (
                [data_ini, data_fim_consulta - timedelta(days=1), cod_empresa]
                + params_filiais
                + [
                    cod_empresa, data_ini - timedelta(days=1), data_fim - timedelta(days=1),
                    cod_empresa, data_ini - timedelta(days=1), data_fim - timedelta(days=1),
                    cod_empresa,
                    cod_empresa,
                ]
            )

            cur.execute(sql, params)
            registros = cur.fetchall() or []
            compensacoes = compensacoes_de_venda(
                cur, cod_empresa, data_ini, data_fim_consulta - timedelta(days=1)
            )

            linhas_dict = {}
            dias_com_medicao = set()
            for r in registros:
                chave = (r["cod_filial"], r["nome_filial"], r["cod_produto"], r["produto"])
                if chave not in linhas_dict:
                    linhas_dict[chave] = {
                        "cod_filial": r["cod_filial"],
                        "nome_filial": r["nome_filial"],
                        "cod_produto": r["cod_produto"],
                        "produto": r["produto"],
                        "dias": {d: 0 for d in ordem_colunas},
                        "saldo": 0,
                        "compensados": {},
                    }
                valor = float(r["perda_sobra"] or 0)
                dia = r["dia"]
                comp = compensacoes.get((r["cod_filial"], r["cod_produto"], dia))
                if comp:
                    valor += comp["litros"]
                    linhas_dict[chave]["compensados"][dia] = comp["texto"]
                linhas_dict[chave]["dias"][dia] = valor
                linhas_dict[chave]["saldo"] += valor
                if r["tem_medicao"]:
                    dias_com_medicao.add(dia)

            linhas = list(linhas_dict.values())

            totais_filiais = {}
            total_geral = {"dias": {d: 0 for d in ordem_colunas}, "saldo": 0}

            for l in linhas:
                cf = l["cod_filial"]
                if cf not in totais_filiais:
                    totais_filiais[cf] = {"dias": {d: 0 for d in ordem_colunas}, "saldo": 0}
                for d in ordem_colunas:
                    v = l["dias"][d]
                    totais_filiais[cf]["dias"][d] += v
                    total_geral["dias"][d] += v
                totais_filiais[cf]["saldo"] += l["saldo"]
                total_geral["saldo"] += l["saldo"]

            colunas = [d for d in ordem_colunas if d in dias_com_medicao]

            # saldo = soma apenas dos dias visíveis na tela
            for l in linhas:
                l["saldo"] = sum(l["dias"][d] for d in colunas)
            for cf in totais_filiais:
                totais_filiais[cf]["saldo"] = sum(totais_filiais[cf]["dias"][d] for d in colunas)
            total_geral["saldo"] = sum(total_geral["dias"][d] for d in colunas)

        else:  # vis == "ano"
            data_ini_ano = date(ano, 1, 1)
            data_fim_ano = date(ano + 1, 1, 1)

            if data_ini_ano <= limite_dia < data_fim_ano:
                data_fim_consulta_ano = limite_dia + timedelta(days=1)
            else:
                data_fim_consulta_ano = data_fim_ano

            # inclui vendas/descarregos de dez/ano-1 para calcular perda do dia 1 de jan
            data_ini_vendas = date(ano, 1, 1) - timedelta(days=1)

            sql = f"""
                WITH datas AS (
                    SELECT generate_series(%s::date, %s::date, interval '1 day')::date AS data_base
                ),
                {BASE_CTE},
                {VENDAS_CTE},
                {DESCARREGOS_CTE},

                diario AS (
                    SELECT
                        b.cod_filial,
                        b.nome_filial,
                        b.cod_produto,
                        b.produto,
                        EXTRACT(MONTH FROM d.data_base)::int AS mes_col,
                        CASE
                            WHEN d.data_base >= '2026-05-01' AND d.data_base <= '2026-06-01' THEN 0
                            -- sem medição do dia anterior (1ª medição do posto, recém
                            -- implantado): não há base pra calcular perda/sobra, zera.
                            WHEN ma.quantidade_medida IS NULL THEN 0
                            -- sem medição do próprio dia: tanque não medido não é tanque vazio.
                            WHEN mat.quantidade_medida IS NULL THEN 0
                            ELSE COALESCE(mat.quantidade_medida, 0)
                                 - (
                                     COALESCE(ma.quantidade_medida, 0)
                                     + COALESCE(ds.descarregos, 0)
                                     - COALESCE(v.vendas, 0)
                                 )
                        END AS perda_sobra_dia,
                        (mat.quantidade_medida IS NOT NULL OR ma.quantidade_medida IS NOT NULL) AS tem_medicao_dia
                    FROM base b
                    CROSS JOIN datas d
                    LEFT JOIN medicoes ma
                      ON ma.cod_empresa = %s
                     AND ma.cod_filial = b.cod_filial
                     AND ma.cod_produto = b.cod_produto
                     AND ma.data_medicao = d.data_base - interval '1 day'
                    LEFT JOIN vendas v
                      ON v.cod_filial = b.cod_filial
                     AND v.cod_produto = b.cod_produto
                     AND v.data = d.data_base - interval '1 day'
                    LEFT JOIN descarregos ds
                      ON ds.cod_filial = b.cod_filial
                     AND ds.cod_produto = b.cod_produto
                     AND ds.data_descarrego = d.data_base - interval '1 day'
                    LEFT JOIN medicoes mat
                      ON mat.cod_empresa = %s
                     AND mat.cod_filial = b.cod_filial
                     AND mat.cod_produto = b.cod_produto
                     AND mat.data_medicao = d.data_base
                )

                SELECT
                    cod_filial,
                    nome_filial,
                    cod_produto,
                    produto,
                    mes_col,
                    SUM(perda_sobra_dia) AS perda_sobra,
                    BOOL_OR(tem_medicao_dia) AS tem_medicao
                FROM diario
                GROUP BY cod_filial, nome_filial, cod_produto, produto, mes_col
                ORDER BY cod_filial, cod_produto, mes_col
            """

            params = (
                [date(ano, 1, 1), data_fim_consulta_ano - timedelta(days=1), cod_empresa]
                + params_filiais
                + [
                    cod_empresa, data_ini_vendas, data_fim_ano,
                    cod_empresa, data_ini_vendas, data_fim_ano,
                    cod_empresa,
                    cod_empresa,
                ]
            )

            cur.execute(sql, params)
            registros = cur.fetchall() or []
            # por mês: só pesa o par que cai em meses diferentes
            compensacoes = {}
            for (cf, cp, dia), comp in compensacoes_de_venda(
                cur, cod_empresa, date(ano, 1, 1), data_fim_consulta_ano - timedelta(days=1)
            ).items():
                do_mes = compensacoes.setdefault((cf, cp, dia.month), {"litros": 0.0, "textos": []})
                do_mes["litros"] += comp["litros"]
                if comp["texto"] not in do_mes["textos"]:
                    do_mes["textos"].append(comp["texto"])

            linhas_dict = {}
            meses_com_medicao = set()
            for r in registros:
                chave = (r["cod_filial"], r["nome_filial"], r["cod_produto"], r["produto"])
                if chave not in linhas_dict:
                    linhas_dict[chave] = {
                        "cod_filial": r["cod_filial"],
                        "nome_filial": r["nome_filial"],
                        "cod_produto": r["cod_produto"],
                        "produto": r["produto"],
                        "meses": {m: 0 for m in range(1, 13)},
                        "saldo": 0,
                        "compensados": {},
                    }
                valor = float(r["perda_sobra"] or 0)
                m_col = int(r["mes_col"])
                comp = compensacoes.get((r["cod_filial"], r["cod_produto"], m_col))
                if comp and abs(comp["litros"]) >= 0.005:
                    valor += comp["litros"]
                    linhas_dict[chave]["compensados"][m_col] = " ".join(comp["textos"])
                linhas_dict[chave]["meses"][m_col] = valor
                linhas_dict[chave]["saldo"] += valor
                if r["tem_medicao"]:
                    meses_com_medicao.add(m_col)

            linhas = list(linhas_dict.values())

            totais_filiais = {}
            total_geral = {"meses": {m: 0 for m in range(1, 13)}, "saldo": 0}

            for l in linhas:
                cf = l["cod_filial"]
                if cf not in totais_filiais:
                    totais_filiais[cf] = {"meses": {m: 0 for m in range(1, 13)}, "saldo": 0}
                for m in range(1, 13):
                    v = l["meses"][m]
                    totais_filiais[cf]["meses"][m] += v
                    total_geral["meses"][m] += v
                totais_filiais[cf]["saldo"] += l["saldo"]
                total_geral["saldo"] += l["saldo"]

            colunas = sorted([
                m for m in range(1, 13)
                if m in meses_com_medicao
            ])

            # saldo = soma apenas dos meses visíveis na tela
            for l in linhas:
                l["saldo"] = sum(l["meses"][m] for m in colunas)
            for cf in totais_filiais:
                totais_filiais[cf]["saldo"] = sum(totais_filiais[cf]["meses"][m] for m in colunas)
            total_geral["saldo"] = sum(total_geral["meses"][m] for m in colunas)

            ultimo_dia = None

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar perdas e sobras: {e}", "error")
        linhas = []
        totais_filiais = {}
        total_geral = {"dias": {}, "saldo": 0} if vis == "mes" else {"meses": {}, "saldo": 0}
        colunas = []
        ultimo_dia = None

    finally:
        cur.close()
        conn.close()

    # aplica o filtro de saldo e recalcula os totais só com as linhas visíveis
    if filtro_tipo != "todos" or limite_positivo is not None or limite_negativo is not None:
        linhas = [l for l in linhas if _linha_passa_filtro(l["saldo"])]

        chave_periodo = "dias" if vis == "mes" else "meses"
        todas_chaves = colunas

        totais_filiais = {}
        total_geral = {chave_periodo: {k: 0 for k in todas_chaves}, "saldo": 0}

        for l in linhas:
            cf = l["cod_filial"]
            if cf not in totais_filiais:
                totais_filiais[cf] = {chave_periodo: {k: 0 for k in todas_chaves}, "saldo": 0}
            for k in todas_chaves:
                v = l[chave_periodo][k]
                totais_filiais[cf][chave_periodo][k] += v
                total_geral[chave_periodo][k] += v
            totais_filiais[cf]["saldo"] += l["saldo"]
            total_geral["saldo"] += l["saldo"]

    # total das perdas (saldo negativo) e das sobras (saldo positivo) entre
    # as linhas visíveis na tela — pra bater o olho sem somar na mão.
    total_negativos = sum(l["saldo"] for l in linhas if l["saldo"] < 0)
    total_positivos = sum(l["saldo"] for l in linhas if l["saldo"] > 0)

    # Blocos Perdas e Sobras: uma linha por filial × produto com o saldo do
    # período, do maior para o menor (perda maior em módulo primeiro). O mapa
    # de calor é de cada bloco: a maior perda no vermelho mais forte, a maior
    # sobra no verde mais forte — e as menores clareando até quase branco.
    def _cor_bloco(valor, maximo, rgb_forte):
        if not maximo:
            return ""
        r = max(0.0, min(1.0, abs(valor) / maximo))
        r = 0.12 + 0.88 * r
        cor = [round(255 - (255 - c) * r) for c in rgb_forte]
        return "#%02x%02x%02x" % tuple(cor)

    def _texto_bloco(valor, maximo):
        return "#fff" if maximo and abs(valor) / maximo > 0.55 else "#111"

    bloco_perdas = sorted(
        [l for l in linhas if round(l["saldo"], 2) < 0], key=lambda l: l["saldo"]
    )
    bloco_sobras = sorted(
        [l for l in linhas if round(l["saldo"], 2) > 0], key=lambda l: -l["saldo"]
    )
    max_perda = max((abs(l["saldo"]) for l in bloco_perdas), default=0)
    max_sobra = max((l["saldo"] for l in bloco_sobras), default=0)
    blocos_perdas_sobras = [
        {
            "titulo": "PERDAS",
            "classe": "bloco-perdas",
            "total": sum(l["saldo"] for l in bloco_perdas),
            "linhas": [
                {**l, "cor": _cor_bloco(l["saldo"], max_perda, (198, 40, 40)),
                 "cor_texto": _texto_bloco(l["saldo"], max_perda)}
                for l in bloco_perdas
            ],
        },
        {
            "titulo": "SOBRAS",
            "classe": "bloco-sobras",
            "total": sum(l["saldo"] for l in bloco_sobras),
            "linhas": [
                {**l, "cor": _cor_bloco(l["saldo"], max_sobra, (46, 125, 50)),
                 "cor_texto": _texto_bloco(l["saldo"], max_sobra)}
                for l in bloco_sobras
            ],
        },
    ]

    anos_disponiveis = sorted(set(range(hoje.year - 3, hoje.year + 1)) | {ano})

    def _url_navegacao(mes_dest, ano_dest):
        partes = [f"vis={vis}", f"sel_mes={mes_dest}", f"sel_ano={ano_dest}"]
        if exibicao != "grade":
            partes.append(f"exibicao={exibicao}")
        partes.append(f"dia_inicio={dia_inicio}")
        partes.append(f"incluir_hoje={1 if incluir_hoje else 0}")
        partes.append("flt=1")
        partes.append(f"filtro_tipo={filtro_tipo}")
        if limite_positivo is not None:
            partes.append(f"limite_positivo={limite_positivo}")
        if limite_negativo is not None:
            partes.append(f"limite_negativo={limite_negativo}")
        for fcod in sorted(filiais_selecionadas):
            partes.append(f"sel_filial={fcod}")
        return url_for("operacoes.consultar_perdas_sobras") + "?" + "&".join(partes)

    if mes == 1:
        mes_anterior, ano_do_mes_anterior = 12, ano - 1
    else:
        mes_anterior, ano_do_mes_anterior = mes - 1, ano

    if mes == 12:
        mes_seguinte, ano_do_mes_seguinte = 1, ano + 1
    else:
        mes_seguinte, ano_do_mes_seguinte = mes + 1, ano

    url_mes_anterior = _url_navegacao(mes_anterior, ano_do_mes_anterior)
    url_mes_seguinte = _url_navegacao(mes_seguinte, ano_do_mes_seguinte)
    url_ano_anterior = _url_navegacao(mes, ano - 1)
    url_ano_seguinte = _url_navegacao(mes, ano + 1)

    # Datas sugeridas nos campos: o período em uso, ou o mês com o dia de início.
    if periodo_ativo:
        campo_de, campo_ate = periodo_de, periodo_ate
    else:
        _prim = date(ano, mes, 1)
        _prox = date(ano + 1, 1, 1) if mes == 12 else date(ano, mes + 1, 1)
        campo_de = _prim + timedelta(days=dia_inicio - 1)
        campo_ate = _prox + timedelta(days=dia_inicio - 2)
    url_limpar_periodo = _url_navegacao(mes, ano)
    # cabeçalho com dd/mm quando as colunas cruzam meses fora do padrão
    colunas_com_mes = bool(
        vis == "mes" and periodo_ativo and colunas
        and (colunas[0].month, colunas[0].year) != (colunas[-1].month, colunas[-1].year)
    )

    tem_compensacao = any(l.get("compensados") for l in linhas)

    return render_template(
        "consultar_perdas_sobras.html",
        tem_compensacao=tem_compensacao,
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        vis=vis,
        desloc=desloc,
        dia_inicio=dia_inicio,
        incluir_hoje=incluir_hoje,
        hoje_rotulo=hoje.strftime("%d/%m"),
        dias_inicio_opcoes=list(range(1, max_dia_inicio + 1)),
        periodo_ativo=periodo_ativo,
        campo_de=campo_de.isoformat(),
        campo_ate=campo_ate.isoformat(),
        url_limpar_periodo=url_limpar_periodo,
        colunas_com_mes=colunas_com_mes,
        ano=ano,
        mes=mes,
        mes_num=mes,
        filiais_disponiveis=filiais_disponiveis,
        filiais_selecionadas=filiais_selecionadas,
        mostrar_filtro_filiais=mostrar_filtro_filiais,
        url_mes_anterior=url_mes_anterior,
        url_mes_seguinte=url_mes_seguinte,
        url_ano_anterior=url_ano_anterior,
        url_ano_seguinte=url_ano_seguinte,
        ano_num=ano,
        anos_disponiveis=anos_disponiveis,
        ultimo_dia=ultimo_dia,
        colunas=colunas,
        linhas=linhas,
        totais_filiais=totais_filiais,
        total_geral=total_geral,
        filtro_tipo=filtro_tipo,
        limite_positivo=limite_positivo,
        limite_negativo=limite_negativo,
        total_negativos=total_negativos,
        total_positivos=total_positivos,
        exibicao=exibicao,
        blocos_perdas_sobras=blocos_perdas_sobras,
        url_voltar=url_for("operacoes.menu_perdas_sobras"),
        texto_voltar="← Voltar",
    )
        

# --------------------------------
# AJAX - SALVAR PRECOS
# --------------------------------
@operacoes_bp.route("/precos-compra/ajax-salvar", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_PRECO_COMPRA",
    redirecionar_para="operacoes.menu_operacoes",
)
def ajax_salvar_preco_compra():
    if "id_usuario" not in session:
        return {"ok": False, "erro": "Sessão expirada"}, 401

    if "cod_empresa" not in session:
        return {"ok": False, "erro": "Empresa não selecionada"}, 400

    cod_empresa = str(session["cod_empresa"]).strip()

    data_preco = (request.form.get("data_preco") or "").strip()
    cod_produto = str(request.form.get("cod_produto") or "").strip()
    valor_txt = (request.form.get("valor") or "").strip()

    if not data_preco or not cod_produto:
        return {"ok": False, "erro": "Dados incompletos."}, 400

    valor_txt = valor_txt.replace(".", "").replace(",", ".")
    try:
        preco = float(valor_txt) if valor_txt else 0.0
    except ValueError:
        return {"ok": False, "erro": "Valor inválido."}, 400

    try:
        date.fromisoformat(data_preco)
    except ValueError:
        return {"ok": False, "erro": "Data inválida."}, 400

    # Preço de compra não obedece ao Bloquear Movimentações (18/12/2026): a
    # Logística precisa do preço do dia para montar os carregamentos. A trava
    # dele é só a de uma semana.
    if preco_compra_travado(data_preco):
        return {"ok": False, "erro": msg_preco_compra_travado(data_preco)}, 403

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            INSERT INTO precos_compra (
                cod_empresa,
                data_preco,
                cod_produto,
                preco_compra,
                criado_em,
                atualizado_em
            )
            VALUES (%s, %s, %s, %s, NOW(), NOW())
            ON CONFLICT (cod_empresa, data_preco, cod_produto)
            DO UPDATE SET
                preco_compra = EXCLUDED.preco_compra,
                atualizado_em = NOW()
        """, (cod_empresa, data_preco, cod_produto, preco))

        conn.commit()
        return {"ok": True}
    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500
    finally:
        cur.close()
        conn.close()

# --------------------------------
# AJAX - SALVAR MEDICOES
# --------------------------------

@operacoes_bp.route("/medicoes/ajax-salvar", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_MEDICOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def ajax_salvar_medicao():
    if "id_usuario" not in session:
        return {"ok": False, "erro": "Sessão expirada"}, 401

    if "cod_empresa" not in session:
        return {"ok": False, "erro": "Empresa não selecionada"}, 400

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    cod_filial_txt = (request.form.get("cod_filial") or "").strip()
    if not cod_filial_txt.isdigit():
        return {"ok": False, "erro": "Selecione a filial."}, 400

    cod_filial = int(cod_filial_txt)
    cod_produto = str(request.form.get("cod_produto") or "").strip()
    campo = str(request.form.get("campo") or "").strip()
    valor_txt = (request.form.get("valor") or "").strip()

    if not cod_filial or not cod_produto or not campo:
        return {"ok": False, "erro": "Dados incompletos."}, 400

    campos_permitidos = {
        "quantidade_medida",
        "quantidade_descarregada",
        "quantidade_vendida",
    }

    if campo not in campos_permitidos:
        return {"ok": False, "erro": "Campo inválido."}, 400

    if tipo_global != "superusuario":
        filiais_permitidas = [int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)]

        if cod_filial not in filiais_permitidas:
            return {"ok": False, "erro": "Filial não permitida para este usuário."}, 403

    valor_txt = valor_txt.replace(".", "").replace(",", ".")

    try:
        quantidade = float(valor_txt) if valor_txt else 0.0
    except ValueError:
        quantidade = 0.0

    hoje = hoje_br()



    data_medicao_txt = (request.form.get("data_medicao") or hoje.isoformat()).strip()

    try:
        data_medicao = date.fromisoformat(data_medicao_txt)
    except ValueError:
        data_medicao = hoje


    conn = get_connection()
    cur = conn.cursor()

    try:
        datas_permitidas = datas_medicao_permitidas(cur, cod_empresa, hoje)

        if data_medicao not in datas_permitidas:
            return {"ok": False, "erro": "Data de medição não permitida."}, 400

        if data_bloqueada(cur, cod_empresa, data_medicao):
            return {"ok": False, "erro": msg_data_bloqueada(data_medicao)}, 403
        cur.execute(
            """
            INSERT INTO medicoes (
                cod_empresa,
                cod_filial,
                data_medicao,
                cod_produto,
                quantidade_medida,
                quantidade_descarregada,
                quantidade_vendida,
                criado_em,
                atualizado_em
            )
            VALUES (
                %s, %s, %s, %s,
                CASE WHEN %s = 'quantidade_medida' THEN %s ELSE 0 END,
                CASE WHEN %s = 'quantidade_descarregada' THEN %s ELSE 0 END,
                CASE WHEN %s = 'quantidade_vendida' THEN %s ELSE 0 END,
                NOW(), NOW()
            )
            ON CONFLICT (cod_empresa, cod_filial, data_medicao, cod_produto)
            DO UPDATE SET
                quantidade_medida = CASE
                    WHEN %s = 'quantidade_medida' THEN %s
                    ELSE medicoes.quantidade_medida
                END,
                quantidade_descarregada = CASE
                    WHEN %s = 'quantidade_descarregada' THEN %s
                    ELSE medicoes.quantidade_descarregada
                END,
                quantidade_vendida = CASE
                    WHEN %s = 'quantidade_vendida' THEN %s
                    ELSE medicoes.quantidade_vendida
                END,
                atualizado_em = NOW()
            """,
            (
                cod_empresa, cod_filial, data_medicao, cod_produto,
                campo, quantidade,
                campo, quantidade,
                campo, quantidade,
                campo, quantidade,
                campo, quantidade,
                campo, quantidade,
            ),
        )

        conn.commit()
        return {"ok": True}

    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500

    finally:
        cur.close()
        conn.close()


# --------------------------------
# DESCARREGO A PARTIR DE INFORMAR MEDIÇÕES
# --------------------------------
# O lápis ao lado de "Quantidade Descarregada" abre uma janela: escolhe a
# compra pendente (trânsito) daquele produto/filial, informa a quantidade
# que o gerente apurou, o motorista e a hora. Grava em medicoes_descarregos
# (migrations/criar_medicoes_descarregos.sql) — tabela própria, separada de
# descarregos_combustiveis — e soma o total do dia em
# medicoes.quantidade_descarregada, o campo que a tela já mostra.
#
# São DUAS quantidades distintas: esta aqui é o controle do gerente (gera a
# diferença mostrada na tela e em Perdas e Sobras por Motorista); a de
# descarregos_combustiveis é a que o departamento de Operações digita em
# Informar Descarregos e manda em estoque/compras — não pode ser tocada
# por este lançamento, por isso a tabela separada.
#
# A data gravada (data_descarrego) é sempre a véspera de data_medicao —
# ver _data_descarrego_da_medicao.
#
# Dados antigos (digitados direto no campo, sem essa janela) não têm linha
# em medicoes_descarregos: ficam como estão, ninguém volta para preenchê-los.

def _filial_permitida_medicao(id_usuario, cod_empresa, tipo_global, cod_filial):
    if tipo_global == "superusuario":
        return True
    return cod_filial in [int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)]


def _data_descarrego_da_medicao(data_medicao):
    """O descarrego lançado numa medição é sempre do dia anterior ao da
    medição — esse lançamento é feito na tela de Informar Medições, não na
    data real do descarrego."""
    return data_medicao - timedelta(days=1)


def _recalcular_descarregado_medicao(cur, cod_empresa, cod_filial, cod_produto, data_medicao, data_descarrego):
    """Soma os lançamentos de medicoes_descarregos do dia/filial/produto e
    grava em medicoes. Esse é o controle do gerente (diferença mostrada na
    tela) — nunca descarregos_combustiveis, que é a quantidade do
    departamento de Operações e manda em estoque/compras; esta aqui não
    pode tocar naquela.

    data_medicao é a medição que mostra o total (coluna em medicoes);
    data_descarrego é a véspera de data_medicao, dia gravado em
    medicoes_descarregos. Preserva quantidade_medida e quantidade_vendida —
    só a quantidade descarregada é recalculada aqui."""
    cur.execute("""
        SELECT COALESCE(SUM(quantidade_descarregada), 0) AS soma
        FROM medicoes_descarregos
        WHERE cod_empresa = %s
          AND cod_filial = %s
          AND cod_produto = %s
          AND data_descarrego = %s
    """, (cod_empresa, cod_filial, cod_produto, data_descarrego))
    soma = float(cur.fetchone()["soma"] or 0)

    cur.execute("""
        INSERT INTO medicoes (
            cod_empresa, cod_filial, data_medicao, cod_produto,
            quantidade_medida, quantidade_descarregada, quantidade_vendida,
            criado_em, atualizado_em
        )
        VALUES (%s, %s, %s, %s, 0, %s, 0, NOW(), NOW())
        ON CONFLICT (cod_empresa, cod_filial, data_medicao, cod_produto)
        DO UPDATE SET
            quantidade_descarregada = EXCLUDED.quantidade_descarregada,
            atualizado_em = NOW()
    """, (cod_empresa, cod_filial, data_medicao, cod_produto, soma))

    return soma


def _diferenca_total_medicao(cur, cod_empresa, cod_filial, cod_produto, data_descarrego):
    """Soma das diferenças (descarregado − comprado) dos lançamentos do
    gerente em medicoes_descarregos do dia/filial/produto — a mesma conta
    de Perdas e Sobras por Motorista, só que para um produto/dia só.
    data_descarrego é o dia gravado em medicoes_descarregos (véspera da
    data_medicao). None quando não há nenhum lançamento vinculado a compra
    (nada a mostrar na tela principal)."""
    cur.execute("""
        SELECT SUM(d.quantidade_descarregada - cc.quantidade_comprada) AS diferenca
        FROM medicoes_descarregos d
        JOIN compras_combustiveis cc
          ON cc.cod_empresa = d.cod_empresa
         AND cc.id_compra = d.id_compra
        WHERE d.cod_empresa = %s
          AND d.cod_filial = %s
          AND d.cod_produto = %s
          AND d.data_descarrego = %s
    """, (cod_empresa, cod_filial, cod_produto, data_descarrego))
    r = cur.fetchone()
    return float(r["diferenca"]) if r and r["diferenca"] is not None else None


@operacoes_bp.route("/medicoes/descarregos/pendentes", methods=["GET"])
def api_medicoes_descarregos_pendentes():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return {"ok": False, "erro": "Sessão expirada."}, 401

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global != "superusuario" and not usuario_tem_permissao(
        id_usuario, cod_empresa, "OPERACOES", "INFORMAR_MEDICOES"
    ):
        return {"ok": False, "erro": "Sem permissão."}, 403

    cod_filial_txt = (request.args.get("cod_filial") or "").strip()
    cod_produto = (request.args.get("cod_produto") or "").strip()

    if not cod_filial_txt.isdigit() or not cod_produto:
        return {"ok": False, "erro": "Dados incompletos."}, 400

    cod_filial = int(cod_filial_txt)

    if not _filial_permitida_medicao(id_usuario, cod_empresa, tipo_global, cod_filial):
        return {"ok": False, "erro": "Filial não permitida."}, 403

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        # Pendentes da filial: as compras dela, com o que ainda não foi
        # emprestado nem descarregado (SQL_LIVRE_EMPRESTIMO), mais as
        # quantidades que outras filiais liberaram para ela.
        cur.execute(f"""
            SELECT p.*, fc.nome_fornecedor
            FROM (
                SELECT
                    cc.id_compra, cc.data_compra, cc.id_fornecedor,
                    cc.quantidade_comprada,
                    {SQL_LIVRE_EMPRESTIMO} AS saldo,
                    FALSE AS emprestimo,
                    NULL::numeric AS quantidade_liberada,
                    NULL::text AS nome_filial_origem
                FROM compras_combustiveis cc
                WHERE cc.cod_empresa = %s
                  AND cc.cod_produto = %s
                  AND cc.status = 'ABERTA'
                  AND cc.cod_filial = %s

                UNION ALL

                SELECT
                    cc.id_compra, cc.data_compra, cc.id_fornecedor,
                    cc.quantidade_comprada,
                    {SQL_SALDO_DESTINO_EMPRESTIMO} AS saldo,
                    TRUE AS emprestimo,
                    emp.quantidade_liberada,
                    fo.nome_filial AS nome_filial_origem
                FROM emprestimos_medicoes_descarregos emp
                JOIN compras_combustiveis cc
                  ON cc.cod_empresa = emp.cod_empresa AND cc.id_compra = emp.id_compra
                LEFT JOIN filiais fo
                  ON fo.cod_empresa = emp.cod_empresa AND fo.cod_filial = emp.cod_filial_origem
                WHERE emp.cod_empresa = %s
                  AND emp.status = 'ATIVO'
                  AND emp.cod_filial_destino = %s
                  AND cc.cod_produto = %s
                  AND cc.status = 'ABERTA'
            ) p
            LEFT JOIN fornecedores_combustiveis fc
              ON fc.id_fornecedor = p.id_fornecedor
            WHERE p.saldo > 0
            ORDER BY p.data_compra, p.id_compra
        """, (cod_empresa, cod_produto, cod_filial, cod_empresa, cod_filial, cod_produto))
        linhas = cur.fetchall() or []
    finally:
        cur.close()
        conn.close()

    pendentes = [{
        "id_compra": l["id_compra"],
        "data_compra": l["data_compra"].strftime("%d/%m/%Y"),
        "fornecedor": l["nome_fornecedor"] or "",
        "quantidade_comprada": float(l["quantidade_comprada"] or 0),
        "saldo": float(l["saldo"] or 0),
        "emprestimo": bool(l["emprestimo"]),
        "quantidade_liberada": float(l["quantidade_liberada"] or 0),
        "filial_origem": l["nome_filial_origem"] or "",
    } for l in linhas]

    return {"ok": True, "pendentes": pendentes}


@operacoes_bp.route("/medicoes/descarregos/listar", methods=["GET"])
def api_medicoes_descarregos_listar():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return {"ok": False, "erro": "Sessão expirada."}, 401

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global != "superusuario" and not usuario_tem_permissao(
        id_usuario, cod_empresa, "OPERACOES", "INFORMAR_MEDICOES"
    ):
        return {"ok": False, "erro": "Sem permissão."}, 403

    cod_filial_txt = (request.args.get("cod_filial") or "").strip()
    cod_produto = (request.args.get("cod_produto") or "").strip()
    data_medicao_txt = (request.args.get("data_medicao") or "").strip()

    if not cod_filial_txt.isdigit() or not cod_produto or not data_medicao_txt:
        return {"ok": False, "erro": "Dados incompletos."}, 400

    cod_filial = int(cod_filial_txt)

    try:
        data_medicao = date.fromisoformat(data_medicao_txt)
    except ValueError:
        return {"ok": False, "erro": "Data inválida."}, 400

    data_descarrego = _data_descarrego_da_medicao(data_medicao)

    if not _filial_permitida_medicao(id_usuario, cod_empresa, tipo_global, cod_filial):
        return {"ok": False, "erro": "Filial não permitida."}, 403

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT
                d.id_medicao_descarrego AS id_descarrego,
                d.id_compra,
                cc.data_compra,
                fc.nome_fornecedor,
                cc.quantidade_comprada,
                d.quantidade_descarregada,
                d.id_motorista,
                m.nome AS nome_motorista,
                d.hora_descarrego
            FROM medicoes_descarregos d
            LEFT JOIN compras_combustiveis cc
              ON cc.cod_empresa = d.cod_empresa
             AND cc.id_compra = d.id_compra
            LEFT JOIN fornecedores_combustiveis fc
              ON fc.id_fornecedor = cc.id_fornecedor
            LEFT JOIN logistica_motoristas m
              ON m.id_motorista = d.id_motorista
            WHERE d.cod_empresa = %s
              AND d.cod_filial = %s
              AND d.cod_produto = %s
              AND d.data_descarrego = %s
            ORDER BY d.id_medicao_descarrego
        """, (cod_empresa, cod_filial, cod_produto, data_descarrego))
        linhas = cur.fetchall() or []
    finally:
        cur.close()
        conn.close()

    descarregos = []
    for l in linhas:
        quantidade_comprada = float(l["quantidade_comprada"] or 0)
        quantidade_descarregada = float(l["quantidade_descarregada"] or 0)
        descarregos.append({
            "id_descarrego": l["id_descarrego"],
            "id_compra": l["id_compra"],
            "data_compra": l["data_compra"].strftime("%d/%m/%Y") if l["data_compra"] else "",
            "fornecedor": l["nome_fornecedor"] or "",
            "quantidade_comprada": quantidade_comprada,
            "quantidade_descarregada": quantidade_descarregada,
            "diferenca": quantidade_descarregada - quantidade_comprada,
            "id_motorista": l["id_motorista"],
            "nome_motorista": l["nome_motorista"] or "",
            "hora_descarrego": l["hora_descarrego"].strftime("%H:%M") if l["hora_descarrego"] else "",
        })

    return {"ok": True, "descarregos": descarregos}


@operacoes_bp.route("/medicoes/descarregos/salvar", methods=["POST"])
def api_medicoes_descarregos_salvar():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return {"ok": False, "erro": "Sessão expirada."}, 401

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global != "superusuario" and not usuario_tem_permissao(
        id_usuario, cod_empresa, "OPERACOES", "INFORMAR_MEDICOES"
    ):
        return {"ok": False, "erro": "Sem permissão."}, 403

    cod_filial_txt = (request.form.get("cod_filial") or "").strip()
    cod_produto = (request.form.get("cod_produto") or "").strip()
    data_medicao_txt = (request.form.get("data_medicao") or "").strip()
    id_compra_txt = (request.form.get("id_compra") or "").strip()
    quantidade_txt = (request.form.get("quantidade_descarregada") or "").strip()
    id_motorista_txt = (request.form.get("id_motorista") or "").strip()
    hora_txt = (request.form.get("hora_descarrego") or "").strip()
    id_descarrego_txt = (request.form.get("id_descarrego") or "").strip()

    if not cod_filial_txt.isdigit() or not cod_produto or not data_medicao_txt or not id_compra_txt.isdigit():
        return {"ok": False, "erro": "Dados incompletos."}, 400

    cod_filial = int(cod_filial_txt)
    id_compra = int(id_compra_txt)

    try:
        data_medicao = date.fromisoformat(data_medicao_txt)
    except ValueError:
        return {"ok": False, "erro": "Data inválida."}, 400

    data_descarrego = _data_descarrego_da_medicao(data_medicao)

    if not _filial_permitida_medicao(id_usuario, cod_empresa, tipo_global, cod_filial):
        return {"ok": False, "erro": "Filial não permitida."}, 403

    quantidade_descarregada = parse_valor_br(quantidade_txt)
    if quantidade_descarregada <= 0:
        return {"ok": False, "erro": "Informe uma quantidade maior que zero."}, 400

    if not id_motorista_txt.isdigit():
        return {"ok": False, "erro": "Selecione o motorista."}, 400

    id_motorista = int(id_motorista_txt)

    hora_descarrego = None
    if hora_txt:
        try:
            hora_descarrego = time.fromisoformat(hora_txt)
        except ValueError:
            return {"ok": False, "erro": "Hora inválida."}, 400

    id_descarrego = int(id_descarrego_txt) if id_descarrego_txt.isdigit() else None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        # Descarrego de Informar Medições é lançamento do gerente em
        # medicoes_descarregos, entidade separada do descarrego de
        # Operações (descarregos_combustiveis) — o bloqueio de data de
        # Operações não se aplica aqui.
        cur.execute("""
            SELECT 1 FROM logistica_motoristas
            WHERE id_motorista = %s AND cod_empresa = %s AND ativo = TRUE
        """, (id_motorista, cod_empresa))
        if not cur.fetchone():
            conn.rollback()
            return {"ok": False, "erro": "Motorista inválido."}, 400

        cur.execute("""
            SELECT id_compra, cod_produto, cod_filial
            FROM compras_combustiveis
            WHERE id_compra = %s AND cod_empresa = %s
        """, (id_compra, cod_empresa))
        compra = cur.fetchone()

        if not compra:
            conn.rollback()
            return {"ok": False, "erro": "Compra não encontrada."}, 404

        if str(compra["cod_produto"]).strip() != cod_produto:
            conn.rollback()
            return {"ok": False, "erro": "A compra não é desse produto."}, 400

        compra_e_da_filial = (
            compra["cod_filial"] is not None and int(compra["cod_filial"]) == cod_filial
        )

        if not compra_e_da_filial:
            # A compra pode não ser da filial de quem está lançando porque foi
            # emprestada (Liberar Descarrego de Empréstimo) para ela.
            cur.execute("""
                SELECT 1 FROM emprestimos_medicoes_descarregos
                WHERE id_compra = %s AND cod_empresa = %s
                  AND cod_filial_destino = %s AND status = 'ATIVO'
            """, (id_compra, cod_empresa, cod_filial))
            if not cur.fetchone():
                conn.rollback()
                return {"ok": False, "erro": "A compra não é dessa filial."}, 400

        if id_descarrego is not None:
            cur.execute("""
                SELECT id_medicao_descarrego, id_compra, cod_filial, cod_produto, data_descarrego
                FROM medicoes_descarregos
                WHERE id_medicao_descarrego = %s AND cod_empresa = %s
                FOR UPDATE
            """, (id_descarrego, cod_empresa))
            existente = cur.fetchone()

            if not existente:
                conn.rollback()
                return {"ok": False, "erro": "Descarrego não encontrado."}, 404

            if (existente["cod_filial"] != cod_filial
                    or str(existente["cod_produto"]).strip() != cod_produto
                    or existente["data_descarrego"] != data_descarrego):
                conn.rollback()
                return {"ok": False, "erro": "Descarrego não pertence a esta medição."}, 400

            cur.execute("""
                UPDATE medicoes_descarregos
                SET id_compra = %s,
                    quantidade_descarregada = %s,
                    id_motorista = %s,
                    hora_descarrego = %s,
                    atualizado_em = NOW()
                WHERE id_medicao_descarrego = %s
                  AND cod_empresa = %s
            """, (id_compra, quantidade_descarregada, id_motorista, hora_descarrego,
                  id_descarrego, cod_empresa))
        else:
            cur.execute("""
                INSERT INTO medicoes_descarregos (
                    cod_empresa, data_medicao, data_descarrego, id_compra, cod_filial,
                    cod_produto, quantidade_descarregada, id_motorista, hora_descarrego,
                    criado_em, atualizado_em
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
            """, (cod_empresa, data_medicao, data_descarrego, id_compra, cod_filial,
                  cod_produto, quantidade_descarregada, id_motorista, hora_descarrego))

        soma = _recalcular_descarregado_medicao(
            cur, cod_empresa, cod_filial, cod_produto, data_medicao, data_descarrego
        )
        diferenca = _diferenca_total_medicao(
            cur, cod_empresa, cod_filial, cod_produto, data_descarrego
        )

        conn.commit()

        return {"ok": True, "soma": soma, "diferenca": diferenca}
    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500
    finally:
        cur.close()
        conn.close()


@operacoes_bp.route("/medicoes/descarregos/excluir", methods=["POST"])
def api_medicoes_descarregos_excluir():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return {"ok": False, "erro": "Sessão expirada."}, 401

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global != "superusuario" and not usuario_tem_permissao(
        id_usuario, cod_empresa, "OPERACOES", "INFORMAR_MEDICOES"
    ):
        return {"ok": False, "erro": "Sem permissão."}, 403

    id_descarrego_txt = (request.form.get("id_descarrego") or "").strip()
    cod_filial_txt = (request.form.get("cod_filial") or "").strip()
    cod_produto = (request.form.get("cod_produto") or "").strip()
    data_medicao_txt = (request.form.get("data_medicao") or "").strip()

    if not id_descarrego_txt.isdigit() or not cod_filial_txt.isdigit() or not cod_produto or not data_medicao_txt:
        return {"ok": False, "erro": "Dados incompletos."}, 400

    id_descarrego = int(id_descarrego_txt)
    cod_filial = int(cod_filial_txt)

    try:
        data_medicao = date.fromisoformat(data_medicao_txt)
    except ValueError:
        return {"ok": False, "erro": "Data inválida."}, 400

    data_descarrego = _data_descarrego_da_medicao(data_medicao)

    if not _filial_permitida_medicao(id_usuario, cod_empresa, tipo_global, cod_filial):
        return {"ok": False, "erro": "Filial não permitida."}, 403

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT id_medicao_descarrego, id_compra, cod_filial, cod_produto, data_descarrego
            FROM medicoes_descarregos
            WHERE id_medicao_descarrego = %s AND cod_empresa = %s
            FOR UPDATE
        """, (id_descarrego, cod_empresa))
        existente = cur.fetchone()

        if not existente:
            conn.rollback()
            return {"ok": False, "erro": "Descarrego não encontrado."}, 404

        if (existente["cod_filial"] != cod_filial
                or str(existente["cod_produto"]).strip() != cod_produto
                or existente["data_descarrego"] != data_descarrego):
            conn.rollback()
            return {"ok": False, "erro": "Descarrego não pertence a esta medição."}, 400

        # Mesmo motivo do salvar: bloqueio de data de Operações não vale
        # para medicoes_descarregos.
        cur.execute("""
            DELETE FROM medicoes_descarregos
            WHERE id_medicao_descarrego = %s AND cod_empresa = %s
        """, (id_descarrego, cod_empresa))

        soma = _recalcular_descarregado_medicao(
            cur, cod_empresa, cod_filial, cod_produto, data_medicao, data_descarrego
        )
        diferenca = _diferenca_total_medicao(
            cur, cod_empresa, cod_filial, cod_produto, data_descarrego
        )

        conn.commit()
        return {"ok": True, "soma": soma, "diferenca": diferenca}
    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500
    finally:
        cur.close()
        conn.close()


# --------------------------------
# PERDAS E SOBRAS POR MOTORISTA
# --------------------------------
def _arredondar_mil(valor):
    """Estimativa do 'pedido original' dos descarregos antigos (sem compra
    vinculada): múltiplo de 1.000 L mais próximo do que foi digitado."""
    return round(float(valor or 0) / 1000.0) * 1000.0


@operacoes_bp.route("/medicoes/perdas-sobras-motorista")
@permissao_obrigatoria(
    "OPERACOES",
    "CONSULTAR_PERDAS_SOBRAS_MOTORISTA",
    redirecionar_para="operacoes.menu_medicoes",
)
def consultar_perdas_sobras_motorista():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    hoje = hoje_br()

    data_fim_txt = (request.args.get("data_fim") or "").strip()
    data_ini_txt = (request.args.get("data_ini") or "").strip()

    try:
        data_fim = date.fromisoformat(data_fim_txt) if data_fim_txt else hoje
    except ValueError:
        data_fim = hoje

    try:
        data_ini = date.fromisoformat(data_ini_txt) if data_ini_txt else (data_fim - timedelta(days=30))
    except ValueError:
        data_ini = data_fim - timedelta(days=30)

    if data_ini > data_fim:
        data_ini, data_fim = data_fim, data_ini

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    filiais = []
    motoristas = []
    linhas_motorista = []

    try:
        if tipo_global == "superusuario":
            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s AND ativo = TRUE
                ORDER BY cod_filial
            """, (cod_empresa,))
            filiais = cur.fetchall() or []
        else:
            filiais_permitidas_lista = [
                int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)
            ]

            if not filiais_permitidas_lista:
                flash("Você não possui filiais habilitadas.", "error")
                return redirect(url_for("operacoes.menu_medicoes"))

            cur.execute("""
                SELECT cod_filial, nome_filial
                FROM filiais
                WHERE cod_empresa = %s
                  AND ativo = TRUE
                  AND cod_filial = ANY(%s)
                ORDER BY cod_filial
            """, (cod_empresa, filiais_permitidas_lista))
            filiais = cur.fetchall() or []

        codigos_filiais = [int(f["cod_filial"]) for f in filiais]

        filial_sel_txt = (request.args.get("cod_filial") or "").strip()
        filial_sel = int(filial_sel_txt) if filial_sel_txt.isdigit() else None

        if filial_sel is not None and filial_sel not in codigos_filiais:
            flash("Filial não permitida para este usuário.", "error")
            return redirect(url_for("operacoes.consultar_perdas_sobras_motorista"))

        filiais_consulta = [filial_sel] if filial_sel is not None else codigos_filiais

        cur.execute("""
            SELECT id_motorista, nome
            FROM logistica_motoristas
            WHERE cod_empresa = %s
              AND ativo = TRUE
            ORDER BY nome
        """, (cod_empresa,))
        motoristas = cur.fetchall() or []

        motorista_sel_txt = (request.args.get("id_motorista") or "").strip()
        motorista_sel = int(motorista_sel_txt) if motorista_sel_txt.isdigit() else None

        if not filiais_consulta:
            filiais_consulta = [-1]

        # Lançamentos do gerente em medicoes_descarregos — controle próprio,
        # separado do descarrego real de Operações (descarregos_combustiveis,
        # que não entra aqui e não é tocado por este relatório).
        params_reais = [cod_empresa, cod_empresa, filiais_consulta, data_ini, data_fim]
        filtro_motorista_sql = ""
        if motorista_sel is not None:
            filtro_motorista_sql = "AND d.id_motorista = %s"
            params_reais.append(motorista_sel)

        cur.execute(f"""
            SELECT
                d.id_motorista,
                COALESCE(m.nome, 'Sem motorista registrado') AS motorista,
                COUNT(*) AS qtd_descarregos,
                SUM(d.quantidade_descarregada) AS total_descarregado,
                SUM(d.quantidade_descarregada - cc.quantidade_comprada) AS total_diferenca
            FROM medicoes_descarregos d
            JOIN compras_combustiveis cc
              ON cc.cod_empresa = d.cod_empresa
             AND cc.id_compra = d.id_compra
            LEFT JOIN logistica_motoristas m
              ON m.id_motorista = d.id_motorista
            WHERE d.cod_empresa = %s
              AND cc.cod_empresa = %s
              AND d.cod_filial = ANY(%s)
              AND d.data_descarrego BETWEEN %s AND %s
              {filtro_motorista_sql}
            GROUP BY d.id_motorista, motorista
            ORDER BY motorista
        """, params_reais)
        reais = cur.fetchall() or []

        for r in reais:
            linhas_motorista.append({
                "motorista": r["motorista"],
                "aproximado": False,
                "qtd_descarregos": int(r["qtd_descarregos"] or 0),
                "total_descarregado": float(r["total_descarregado"] or 0),
                "total_diferenca": float(r["total_diferenca"] or 0),
            })

        # Histórico: dia/filial/produto com quantidade descarregada digitada
        # direto no campo (sem passar pela janela) — não tem compra
        # vinculada, então a diferença é uma aproximação (arredondando para
        # o múltiplo de 1.000 L mais próximo).
        if motorista_sel is None:
            cur.execute("""
                SELECT me.quantidade_descarregada
                FROM medicoes me
                WHERE me.cod_empresa = %s
                  AND me.cod_filial = ANY(%s)
                  AND me.data_medicao BETWEEN %s AND %s
                  AND me.quantidade_descarregada > 0
                  AND NOT EXISTS (
                      SELECT 1 FROM medicoes_descarregos d2
                      WHERE d2.cod_empresa = me.cod_empresa
                        AND d2.cod_filial = me.cod_filial
                        AND d2.cod_produto = me.cod_produto
                        AND d2.data_medicao = me.data_medicao
                  )
            """, (cod_empresa, filiais_consulta, data_ini, data_fim))
            historico = cur.fetchall() or []

            if historico:
                total_hist = sum(float(h["quantidade_descarregada"] or 0) for h in historico)
                total_diferenca_hist = sum(
                    float(h["quantidade_descarregada"] or 0) - _arredondar_mil(h["quantidade_descarregada"])
                    for h in historico
                )
                linhas_motorista.append({
                    "motorista": "Histórico (sem compra vinculada — diferença aproximada)",
                    "aproximado": True,
                    "qtd_descarregos": len(historico),
                    "total_descarregado": total_hist,
                    "total_diferenca": total_diferenca_hist,
                })

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar perdas e sobras por motorista: {e}", "error")
        filiais = []
        motoristas = []
        linhas_motorista = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_perdas_sobras_motorista.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        data_ini=data_ini.isoformat(),
        data_fim=data_fim.isoformat(),
        filiais=filiais,
        filial_sel=filial_sel,
        motoristas=motoristas,
        motorista_sel=motorista_sel,
        linhas_motorista=linhas_motorista,
        url_voltar=url_for("operacoes.menu_medicoes"),
        texto_voltar="← Voltar",
    )


# --------------------------------
# AJAX - BUSCAR PREÇO DE COMPRA
# --------------------------------
@operacoes_bp.route("/precos-compra/ajax-buscar", methods=["GET"])
@permissao_obrigatoria(
    "OPERACOES",
    "INFORMAR_MEDICOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def ajax_buscar_preco_compra():
    if "cod_empresa" not in session:
        return {"ok": False, "erro": "Empresa não selecionada"}, 400

    cod_empresa = str(session["cod_empresa"]).strip()
    data_preco = (request.args.get("data") or "").strip()
    cod_produto = (request.args.get("cod_produto") or "").strip()

    if not data_preco or not cod_produto:
        return {"ok": False, "preco": 0}, 400

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT preco_compra
            FROM precos_compra
            WHERE cod_empresa = %s
              AND data_preco = %s
              AND cod_produto = %s
            LIMIT 1
        """, (cod_empresa, data_preco, cod_produto))

        row = cur.fetchone()

        if not row:
            return {"ok": True, "preco": 0}

        return {"ok": True, "preco": float(row["preco_compra"] or 0)}

    finally:
        cur.close()
        conn.close()

# --------------------------------
# CAPACIDADE TANQUES
# --------------------------------       

@operacoes_bp.route("/configuracoes/capacidade-tanques/ajax-salvar", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CADASTRAR_CAPACIDADE_TANQUES",
    redirecionar_para="operacoes.menu_capacidade_tanques",
)
def ajax_salvar_capacidade():
    cod_empresa = str(session["cod_empresa"]).strip()

    try:
        cod_filial = int(request.form.get("cod_filial"))
        cod_produto = str(request.form.get("cod_produto")).strip()
        valor_txt = (request.form.get("capacidade") or "").strip()

        valor_txt = valor_txt.replace(".", "").replace(",", ".")
        capacidade = float(valor_txt) if valor_txt else 0.0

    except:
        return {"ok": False, "erro": "Dados inválidos"}, 400

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            INSERT INTO capacidade_tanques (
                cod_empresa,
                cod_filial,
                cod_produto,
                capacidade_tanque,
                criado_em,
                atualizado_em
            )
            VALUES (%s, %s, %s, %s, NOW(), NOW())
            ON CONFLICT (cod_empresa, cod_filial, cod_produto)
            DO UPDATE SET
                capacidade_tanque = EXCLUDED.capacidade_tanque,
                atualizado_em = NOW()
        """, (cod_empresa, cod_filial, cod_produto, capacidade))

        conn.commit()
        return {"ok": True}

    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500

    finally:
        cur.close()
        conn.close()
@operacoes_bp.route("/configuracoes/capacidade-tanques/multiplos", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CADASTRAR_CAPACIDADE_TANQUES",
    redirecionar_para="operacoes.menu_capacidade_tanques",
)
def ajax_salvar_tanques_multiplos():
    """Grava a composição de tanques de uma filial × produto.

    Recebe a lista inteira e a reescreve na mesma transação. Lista vazia =
    volta a ser tanque único (apaga a composição). Com tanques, exige pelo
    menos dois e que a soma feche com a capacidade cadastrada.
    """
    cod_empresa = str(session["cod_empresa"]).strip()
    dados = request.get_json(silent=True) or {}

    try:
        cod_filial = int(dados.get("cod_filial"))
        cod_produto = str(dados.get("cod_produto") or "").strip()
    except (TypeError, ValueError):
        return {"ok": False, "erro": "Dados inválidos"}, 400
    if not cod_produto or not isinstance(dados.get("tanques"), list):
        return {"ok": False, "erro": "Dados inválidos"}, 400

    tanques = []
    for i, t in enumerate(dados["tanques"], start=1):
        ident = str((t or {}).get("identificacao") or "").strip().upper()
        txt = str((t or {}).get("capacidade") or "").strip()
        try:
            cap = float(txt.replace(".", "").replace(",", ".")) if txt else 0.0
        except ValueError:
            return {"ok": False, "erro": f"Capacidade inválida no tanque {i}."}, 400
        if cap <= 0:
            return {"ok": False, "erro": f"Informe a capacidade do tanque {i}."}, 400
        tanques.append((ident or f"TQ {i}", round(cap, 2)))

    if len(tanques) == 1:
        return {"ok": False, "erro": "Vários tanques precisa de pelo menos dois. "
                                     "Com um só, desmarque a opção."}, 400

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT capacidade_tanque FROM capacidade_tanques
            WHERE cod_empresa = %s AND cod_filial = %s AND cod_produto = %s
            FOR UPDATE
        """, (cod_empresa, cod_filial, cod_produto))
        row = cur.fetchone()
        capacidade = round(float(row[0] or 0), 2) if row else 0.0

        if tanques:
            soma = round(sum(c for _, c in tanques), 2)
            if round(soma * 100) != round(capacidade * 100):
                fmt = lambda v: f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
                return {"ok": False, "erro": (
                    f"A soma dos tanques ({fmt(soma)}) não fecha com a capacidade "
                    f"cadastrada ({fmt(capacidade)}).")}, 400

        cur.execute("""
            DELETE FROM capacidade_tanques_multiplos
            WHERE cod_empresa = %s AND cod_filial = %s AND cod_produto = %s
        """, (cod_empresa, cod_filial, cod_produto))
        for ordem, (ident, cap) in enumerate(tanques, start=1):
            cur.execute("""
                INSERT INTO capacidade_tanques_multiplos
                    (cod_empresa, cod_filial, cod_produto, identificacao, capacidade, ordem)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (cod_empresa, cod_filial, cod_produto, ident, cap, ordem * 10))
        conn.commit()
        return {"ok": True, "tanques": [{"identificacao": i, "capacidade": c} for i, c in tanques]}
    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500
    finally:
        cur.close()
        conn.close()

# ---------------------------------------------------------------------
# CALENDÁRIO DE FERIADOS
# ---------------------------------------------------------------------
@operacoes_bp.route("/configuracoes/feriados", methods=["GET", "POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def feriados_operacoes():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            data_feriado_txt = (request.form.get("data_feriado") or "").strip()
            descricao = (request.form.get("descricao") or "").strip()

            if not data_feriado_txt:
                flash("Informe a data do feriado.", "error")
                return redirect(url_for("operacoes.feriados_operacoes"))

            if not descricao:
                descricao = "Feriado"

            cur.execute("""
                INSERT INTO financeiro_feriados (
                    cod_empresa,
                    data_feriado,
                    descricao,
                    criado_em
                )
                VALUES (%s, %s, %s, NOW())
                ON CONFLICT (cod_empresa, data_feriado)
                DO UPDATE SET
                    descricao = EXCLUDED.descricao
            """, (
                cod_empresa,
                data_feriado_txt,
                descricao
            ))

            conn.commit()
            flash("Feriado salvo com sucesso.", "success")
            return redirect(url_for("operacoes.feriados_operacoes"))

        cur.execute("""
            SELECT
                id,
                cod_empresa,
                data_feriado,
                descricao
            FROM financeiro_feriados
            WHERE cod_empresa = %s
            ORDER BY data_feriado DESC
        """, (cod_empresa,))

        feriados = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar feriados: {e}", "error")
        feriados = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "feriados_operacoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        feriados=feriados,
        url_voltar=url_for("operacoes.menu_configuracoes"),
        texto_voltar="← Voltar",
    )
# ---------------------------------------------------------------------
# EXCLUSÃO DE FERIADOS
# ---------------------------------------------------------------------
@operacoes_bp.route("/configuracoes/feriados/excluir/<int:id_feriado>", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "CONFIGURACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def excluir_feriado_operacoes(id_feriado):
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM financeiro_feriados
            WHERE id = %s
              AND cod_empresa = %s
        """, (id_feriado, cod_empresa))

        conn.commit()
        flash("Feriado excluído com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao excluir feriado: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("operacoes.feriados_operacoes"))

# ---------------------------------------
# BLOQUEAR MOVIMENTAÇÕES
# ---------------------------------------
@operacoes_bp.route("/bloqueios")
@permissao_obrigatoria(
    "OPERACOES",
    "BLOQUEAR_MOVIMENTACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def bloquear_movimentacoes():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    hoje = hoje_br()

    try:
        ano = int(request.args.get("ano") or hoje.year)
        mes = int(request.args.get("mes") or hoje.month)
    except ValueError:
        ano, mes = hoje.year, hoje.month

    if not 1 <= mes <= 12:
        mes = hoje.month

    primeiro_dia = date(ano, mes, 1)
    ultimo_dia = date(ano + (mes == 12), (mes % 12) + 1, 1) - timedelta(days=1)

    todas_as_datas = []
    data_atual = primeiro_dia
    while data_atual <= ultimo_dia:
        todas_as_datas.append(data_atual)
        data_atual += timedelta(days=1)

    conn = get_connection()
    cur = conn.cursor()

    try:
        bloqueadas = datas_bloqueadas(cur, cod_empresa, todas_as_datas)
    finally:
        cur.close()
        conn.close()

    limite = data_limite_bloqueio(hoje)

    dias = [{
        "data": d.isoformat(),
        "data_br": d.strftime("%d/%m/%Y"),
        "dia_semana": DIAS_SEMANA_OPERACOES[d.weekday()],
        "fim_de_semana": d.weekday() >= 5,
        "bloqueada": d in bloqueadas,
        # passou da janela: bloqueado sozinho, sem opção de reabrir
        "automatica": d < limite,
    } for d in todas_as_datas]

    return render_template(
        "bloquear_movimentacoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano,
        mes=mes,
        anos=list(range(hoje.year - 3, hoje.year + 2)),
        meses=MESES_OPERACOES,
        dias=dias,
        dias_limite=DIAS_LIMITE_BLOQUEIO,
        data_limite_br=limite.strftime("%d/%m/%Y"),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/bloqueios/bloquear-ate", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "BLOQUEAR_MOVIMENTACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def bloquear_ate_data():
    """Fecha de uma vez a data escolhida e tudo que ainda estiver aberto atrás.

    É o atalho para a regra da importação em Saldos, que exige a corrente
    inteira fechada. Só precisa varrer até o limite do bloqueio automático —
    antes dele já está tudo fechado sozinho.
    """
    if "cod_empresa" not in session:
        return {"ok": False, "erro": "Sessão expirada"}, 401

    cod_empresa = str(session["cod_empresa"]).strip()
    dados = request.get_json(silent=True) or {}

    try:
        data_ref = date.fromisoformat(str(dados.get("data") or "").strip())
    except ValueError:
        return {"ok": False, "erro": "Data inválida."}, 400

    limite = data_limite_bloqueio()

    datas = []
    dia = data_ref
    while dia >= limite:
        datas.append(dia)
        dia -= timedelta(days=1)

    if not datas:
        return {"ok": True, "bloqueadas": 0}

    conn = get_connection()
    cur = conn.cursor()

    try:
        execute_batch(cur, """
            INSERT INTO operacoes_bloqueios (cod_empresa, data, id_usuario)
            VALUES (%s, %s, %s)
            ON CONFLICT (cod_empresa, data) DO NOTHING
        """, [(cod_empresa, d, session["id_usuario"]) for d in datas], page_size=100)

        conn.commit()
        return {"ok": True, "bloqueadas": len(datas)}

    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500

    finally:
        cur.close()
        conn.close()


@operacoes_bp.route("/bloqueios/alternar", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "BLOQUEAR_MOVIMENTACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def alternar_bloqueio_movimentacoes():
    if "cod_empresa" not in session:
        return {"ok": False, "erro": "Sessão expirada"}, 401

    cod_empresa = str(session["cod_empresa"]).strip()
    dados = request.get_json(silent=True) or {}

    try:
        data_ref = date.fromisoformat(str(dados.get("data") or "").strip())
    except ValueError:
        return {"ok": False, "erro": "Data inválida."}, 400

    bloquear = bool(dados.get("bloquear"))

    if not bloquear and data_ref < data_limite_bloqueio():
        return {
            "ok": False,
            "erro": f"{data_ref.strftime('%d/%m/%Y')} passou de {DIAS_LIMITE_BLOQUEIO} dias "
                    "e não pode mais ser desbloqueada.",
        }, 403

    conn = get_connection()
    cur = conn.cursor()

    try:
        if bloquear:
            cur.execute("""
                INSERT INTO operacoes_bloqueios (cod_empresa, data, id_usuario)
                VALUES (%s, %s, %s)
                ON CONFLICT (cod_empresa, data)
                DO UPDATE SET id_usuario = EXCLUDED.id_usuario,
                              atualizado_em = NOW()
            """, (cod_empresa, data_ref, session["id_usuario"]))
        else:
            cur.execute("""
                DELETE FROM operacoes_bloqueios
                WHERE cod_empresa = %s
                  AND data = %s
            """, (cod_empresa, data_ref))

        conn.commit()
        return {"ok": True, "bloqueada": bloquear}

    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500

    finally:
        cur.close()
        conn.close()


#------------------------------------------
# LIBERAÇÃO TEMPORÁRIA DE DATA DE MEDIÇÃO
#------------------------------------------
# O seletor de Informar Medições só oferece hoje e os domingos/feriados
# imediatamente anteriores (`datas_medicao_permitidas`). Um feriado que
# ficou atrás de um dia útil some do seletor e a medição daquele dia deixa
# de ter como ser digitada. Aqui se abre essa data avulsa, por
# HORAS_LIBERACAO_MEDICOES horas.
#
# Não fura o bloqueio de movimentações: são duas regras independentes, e a
# gravação continua checando `data_bloqueada`. Por isso a ativação recusa
# data bloqueada, apontando para Bloquear Movimentações — a verdade sobre
# o que está fechado mora numa tabela só.

def _liberacao_medicao_json(lib):
    return {
        "id_liberacao": lib["id_liberacao"],
        "data_liberada": lib["data_liberada"].isoformat(),
        "data_liberada_br": lib["data_liberada"].strftime("%d/%m/%Y"),
        "ativado_por": lib["ativado_por"] or "—",
        "expira_em": lib["expira_em"].isoformat(),
    }


@operacoes_bp.route("/liberacao-medicao")
@permissao_obrigatoria(
    "OPERACOES",
    "BLOQUEAR_MOVIMENTACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def liberacao_medicao():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    return render_template(
        "liberacao_medicao.html",
        cod_empresa=str(session["cod_empresa"]).strip(),
        nome_empresa=session.get("nome_empresa", ""),
        horas_liberacao=HORAS_LIBERACAO_MEDICOES,
        hoje_iso=hoje_br().isoformat(),
        url_voltar=url_for("operacoes.menu_operacoes"),
        texto_voltar="← Voltar",
    )


@operacoes_bp.route("/api/liberacao-medicao", methods=["GET"])
@permissao_obrigatoria(
    "OPERACOES",
    "BLOQUEAR_MOVIMENTACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def api_listar_liberacao_medicao():
    cod_empresa = str(session.get("cod_empresa") or "").strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        vigentes = liberacoes_medicao_vigentes(cur, cod_empresa)
        datas = datas_medicao_permitidas(cur, cod_empresa)
    finally:
        cur.close()
        conn.close()

    return {
        "ok": True,
        "horas": HORAS_LIBERACAO_MEDICOES,
        "liberacoes": [_liberacao_medicao_json(l) for l in vigentes],
        "datas_no_seletor": [d.strftime("%d/%m/%Y") for d in datas],
    }


@operacoes_bp.route("/api/liberacao-medicao", methods=["POST"])
@permissao_obrigatoria(
    "OPERACOES",
    "BLOQUEAR_MOVIMENTACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def api_ativar_liberacao_medicao():
    cod_empresa = str(session.get("cod_empresa") or "").strip()
    id_usuario = session.get("id_usuario")
    hoje = hoje_br()

    dados = request.get_json(silent=True) or {}

    try:
        data_liberada = date.fromisoformat(str(dados.get("data_liberada") or "").strip())
    except ValueError:
        return {"ok": False, "erro": "Informe a data a liberar."}, 400

    if data_liberada > hoje:
        return {"ok": False, "erro": "Data futura não pode ser liberada."}, 400

    conn = get_connection()
    cur = conn.cursor()
    try:
        if data_bloqueada(cur, cod_empresa, data_liberada):
            return {
                "ok": False,
                "erro": msg_data_bloqueada(data_liberada)
                        + " Reabra a data em Bloquear Movimentações antes de liberar aqui.",
            }, 403

        cur.execute("""
            INSERT INTO operacoes_liberacao_temporaria
                (cod_empresa, data_liberada, id_usuario_ativou)
            VALUES (%s, %s, %s)
            RETURNING id_liberacao
        """, (cod_empresa, data_liberada, id_usuario))

        conn.commit()
        return {"ok": True, "horas": HORAS_LIBERACAO_MEDICOES}

    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500

    finally:
        cur.close()
        conn.close()


@operacoes_bp.route("/api/liberacao-medicao/<int:id_liberacao>", methods=["DELETE"])
@permissao_obrigatoria(
    "OPERACOES",
    "BLOQUEAR_MOVIMENTACOES",
    redirecionar_para="operacoes.menu_operacoes",
)
def api_revogar_liberacao_medicao(id_liberacao):
    cod_empresa = str(session.get("cod_empresa") or "").strip()

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            UPDATE operacoes_liberacao_temporaria
               SET revogado_em = NOW()
             WHERE id_liberacao = %s
               AND cod_empresa = %s
               AND revogado_em IS NULL
        """, (id_liberacao, cod_empresa))

        # Revogar uma liberação inexistente respondendo "ok" faria a linha
        # sumir da tela e continuar valendo no servidor.
        if cur.rowcount == 0:
            conn.rollback()
            return {"ok": False, "erro": "Liberação não encontrada ou já encerrada."}, 404

        conn.commit()
        return {"ok": True}

    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500

    finally:
        cur.close()
        conn.close()


# Compras em Logística: rotas no mesmo blueprint, em arquivo próprio
from routes import compras_logistica_routes  # noqa: E402,F401
