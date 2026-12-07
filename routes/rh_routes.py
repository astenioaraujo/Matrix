import os
import tempfile

from flask import Blueprint, render_template, session, redirect, url_for, request, flash, jsonify
from db import get_connection
from security_helpers import (
    permissao_obrigatoria,
    usuario_tem_permissao,
    usuario_filiais_ativas,
)
from services.escalas_service import gerar_grade

rh_bp = Blueprint("rh", __name__)

# Arquivo de abastecimentos guardado entre o envio e a confirmacao do mes
# predominante, para que o usuario nao precise selecioná-lo duas vezes.
PASTA_TMP_ABASTECIMENTOS = os.path.join(tempfile.gettempdir(), "matrix_abastecimentos")


# Opções que vivem dentro do submenu Funcionários (01/12/2026).
CHAVES_MENU_FUNCIONARIOS = (
    "pode_funcionarios",
    "pode_consultar_funcionarios",
    "pode_movimentacoes_funcionarios",
    "pode_funcoes",
    "pode_consultar_funcoes",
)

# Qualquer uma delas abre o menu de Fardamentos.
OPCOES_MENU_FARDAMENTOS = (
    "MENU_FARDAMENTOS",
    "SOLICITAR_FARDAMENTOS",
    "CONSULTAR_FARDAMENTOS",
    "ENVIAR_FARDAMENTOS",
    "COMPRA_FARDAMENTOS",
)


# ------------------------------------------
# MENU RH
# ------------------------------------------
@rh_bp.route("/menu")
@permissao_obrigatoria("RH", "MENU")
def menu_rh():
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    tipo_global = str(session.get("tipo_global") or "").strip().lower()

    if tipo_global == "superusuario":
        permissoes = {
            "pode_avaliacoes": True,
            "pode_configuracoes_rh": True,
            "pode_funcionarios": True,
            "pode_consultar_funcionarios": True,
            "pode_movimentacoes_funcionarios": True,
            "pode_funcoes": True,
            "pode_consultar_funcoes": True,
            "pode_escalas": True,
            "pode_consultar_escalas": True,
            "pode_fardamentos": True,
        }
    else:
        permissoes = {
            "pode_avaliacoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "AVALIACOES"
            ),
            "pode_configuracoes_rh": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "CONFIGURACOES_RH"
            ),
            "pode_funcionarios": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "FUNCIONARIOS"
            ),
            "pode_consultar_funcionarios": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "CONSULTAR_FUNCIONARIOS"
            ),
            "pode_movimentacoes_funcionarios": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "MOVIMENTACOES_FUNCIONARIOS"
            ),
            "pode_funcoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "FUNCOES"
            ),
            "pode_consultar_funcoes": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "CONSULTAR_FUNCOES"
            ),
            "pode_escalas": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "ESCALAS"
            ),
            "pode_consultar_escalas": usuario_tem_permissao(
                id_usuario, cod_empresa, "RH", "CONSULTAR_ESCALAS"
            ),
            "pode_fardamentos": any(
                usuario_tem_permissao(id_usuario, cod_empresa, "RH", opcao)
                for opcao in OPCOES_MENU_FARDAMENTOS
            ),
        }

    # Funcionários virou submenu (01/12/2026): o botão aparece com qualquer
    # uma das cinco opções que moram dentro dele.
    permissoes["pode_menu_funcionarios"] = any(
        permissoes[chave] for chave in CHAVES_MENU_FUNCIONARIOS
    )

    return render_template(
        "menu_rh.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        url_voltar=url_for("sistema.selecionar_sistema"),
        texto_voltar="← Voltar",
        **permissoes
    )


# ------------------------------------------
# SUBMENU FUNCIONÁRIOS
# ------------------------------------------
@rh_bp.route("/funcionarios/menu")
@permissao_obrigatoria("RH", "MENU")
def funcionarios_menu():
    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()

    opcoes = {
        "pode_funcionarios": "FUNCIONARIOS",
        "pode_consultar_funcionarios": "CONSULTAR_FUNCIONARIOS",
        "pode_movimentacoes_funcionarios": "MOVIMENTACOES_FUNCIONARIOS",
        "pode_funcoes": "FUNCOES",
        "pode_consultar_funcoes": "CONSULTAR_FUNCOES",
    }
    if session.get("tipo_global") == "superusuario":
        permissoes = {chave: True for chave in opcoes}
    else:
        permissoes = {
            chave: usuario_tem_permissao(id_usuario, cod_empresa, "RH", opcao)
            for chave, opcao in opcoes.items()
        }

    if not any(permissoes.values()):
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("rh.menu_rh"))

    return render_template(
        "menu_rh_funcionarios.html",
        cod_empresa=cod_empresa,
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("rh.menu_rh"),
        texto_voltar="← Voltar",
        **permissoes
    )


# ------------------------------------------
# AVALIAÇÕES
# ------------------------------------------
@rh_bp.route("/avaliacoes")
@permissao_obrigatoria(
    "RH",
    "AVALIACOES",
    redirecionar_para="rh.menu_rh",
)
def avaliacoes():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    return render_template(
        "rh_avaliacoes.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("rh.menu_rh"),
        texto_voltar="← Voltar",
    )


# ------------------------------------------
# IMPORTAR ABASTECIMENTOS
# ------------------------------------------
@rh_bp.route("/abastecimentos/importar", methods=["GET", "POST"])
@permissao_obrigatoria(
    "PERFORMANCES",
    "IMPORTAR_ABASTECIMENTOS",
    redirecionar_para="performances.menu_performance_abastecimentos",
)
def importar_abastecimentos():
    from openpyxl import load_workbook
    import os
    import re
    from collections import Counter
    from uuid import uuid4
    import unicodedata
    from datetime import datetime, date
    from psycopg2.extras import execute_batch

    def normalizar(txt):
        txt = str(txt or "").strip().lower()
        txt = unicodedata.normalize("NFKD", txt)
        txt = "".join(c for c in txt if not unicodedata.combining(c))
        return txt

    def numero(valor):
        if valor is None:
            return 0
        if isinstance(valor, (int, float)):
            return float(valor)

        txt = str(valor).strip()
        if not txt:
            return 0

        txt = txt.replace(".", "").replace(",", ".")

        try:
            return float(txt)
        except:
            return 0

    def data_valida(valor):
        if isinstance(valor, datetime):
            return valor.date()

        if isinstance(valor, date):
            return valor

        if isinstance(valor, str):
            txt = valor.strip()

            for fmt in ("%d/%m/%Y", "%Y-%m-%d"):
                try:
                    return datetime.strptime(txt, fmt).date()
                except:
                    pass

        return None

    def extrair_numero_abastecimentos(txt):
        txt = str(txt or "")
        nums = re.findall(r"\d+", txt.replace(".", ""))

        if not nums:
            return 0

        return int(nums[-1])

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")
    resumo = None

    if request.method == "POST":
        # O arquivo chega de duas formas: no envio normal, e de volta pelo
        # "token" quando o usuario confirma o mes predominante. Guardar o
        # arquivo entre as duas requisicoes evita pedir o upload de novo.
        token = (request.form.get("token") or "").strip()
        caminho_tmp = None
        manter_tmp = False

        if token:
            if not re.fullmatch(r"[A-Za-z0-9_-]+\.xlsx", token):
                flash("Arquivo da confirmacao invalido. Envie o arquivo de novo.", "error")
                return redirect(url_for("rh.importar_abastecimentos"))

            caminho_tmp = os.path.join(PASTA_TMP_ABASTECIMENTOS, token)

            if not os.path.exists(caminho_tmp):
                flash("O arquivo enviado expirou. Envie o arquivo de novo.", "error")
                return redirect(url_for("rh.importar_abastecimentos"))

            nome_arquivo = (request.form.get("nome_arquivo") or token).strip()
        else:
            arquivo = request.files.get("arquivo")

            if not arquivo or arquivo.filename == "":
                flash("Selecione um arquivo.", "error")
                return redirect(url_for("rh.importar_abastecimentos"))

            nome_arquivo = arquivo.filename

            os.makedirs(PASTA_TMP_ABASTECIMENTOS, exist_ok=True)
            token = f"{uuid4().hex}.xlsx"
            caminho_tmp = os.path.join(PASTA_TMP_ABASTECIMENTOS, token)
            arquivo.save(caminho_tmp)

        conn = get_connection()
        cur = conn.cursor()

        try:
            wb = load_workbook(caminho_tmp, data_only=True)
            ws = wb.active

            linhas = []
            mapa = {}

            cod_filial_atual = None
            cache_filiais = {}
            filiais_nao_encontradas = set()

            funcionario_atual = None
            indices_funcionario_atual = []

            for row in ws.iter_rows(values_only=True):
                if not any(row):
                    continue

                col_a_original = str(row[0] or "").strip()
                col_b_original = str(row[1] or "").strip()

                col_a = normalizar(col_a_original)
                col_b = col_b_original.strip()

                # ------------------------------------------
                # QUEBRA DE FILIAL
                # ------------------------------------------
                if "filial" in col_a:
                    nome_filial_importacao = col_b_original.strip()

                    funcionario_atual = None
                    indices_funcionario_atual = []

                    if nome_filial_importacao in cache_filiais:
                        cod_filial_atual = cache_filiais[nome_filial_importacao]
                    else:
                        cur.execute("""
                            SELECT cod_filial
                            FROM filiais
                            WHERE cod_empresa = %s
                              AND (
                                    UPPER(TRIM(COALESCE(nome_filial_importacao, ''))) = UPPER(TRIM(%s))
                                 OR UPPER(TRIM(COALESCE(nome_filial, ''))) = UPPER(TRIM(%s))
                              )
                            LIMIT 1
                        """, (
                            cod_empresa,
                            nome_filial_importacao,
                            nome_filial_importacao,
                        ))

                        filial = cur.fetchone()
                        cod_filial_atual = filial[0] if filial else None

                        if cod_filial_atual is None:
                            filiais_nao_encontradas.add(nome_filial_importacao)

                        cache_filiais[nome_filial_importacao] = cod_filial_atual

                    continue

                # ------------------------------------------
                # LINHA DE TOTAL DO FUNCIONÁRIO
                # Exemplo: Número de Abastecimentos: 3490
                # ------------------------------------------
                if "numero de abastecimentos" in col_a:
                    qtd_abast = extrair_numero_abastecimentos(col_a_original)

                    if indices_funcionario_atual and qtd_abast > 0:
                        linhas[indices_funcionario_atual[0]]["numero_abastecimentos"] = qtd_abast

                    funcionario_atual = None
                    indices_funcionario_atual = []
                    continue

                textos = [normalizar(x) for x in row]
                linha_txt = " ".join(textos)

                # ------------------------------------------
                # DETECTAR CABEÇALHO
                # ------------------------------------------
                if "data" in linha_txt and "produto" in linha_txt and "funcion" in linha_txt:
                    mapa = {}

                    for idx, nome in enumerate(textos):
                        if "data" in nome:
                            mapa["data"] = idx
                        elif "produto" in nome:
                            mapa["produto"] = idx
                        elif "funcion" in nome:
                            mapa["funcionario"] = idx
                        elif "q" in nome and (
                            "abas" in nome
                            or "abast" in nome
                            or "litro" in nome
                            or "volume" in nome
                        ):
                            mapa["quantidade"] = idx
                        elif "medio" in nome or "preco" in nome:
                            mapa["preco"] = idx
                        elif "valor" in nome or "abastec" in nome:
                            mapa["valor"] = idx

                    continue

                if not mapa:
                    continue

                try:
                    data_raw = row[mapa.get("data")]
                    produto = str(row[mapa.get("produto")] or "").strip()
                    funcionario = str(row[mapa.get("funcionario")] or "").strip()
                except:
                    continue

                data_abast = data_valida(data_raw)

                if not data_abast or not produto or not funcionario:
                    continue

                quantidade = numero(row[mapa["quantidade"]]) if "quantidade" in mapa else 0
                preco = numero(row[mapa["preco"]]) if "preco" in mapa else 0
                valor = numero(row[mapa["valor"]]) if "valor" in mapa else 0

                if valor == 0 and quantidade > 0 and preco > 0:
                    valor = quantidade * preco

                chave_funcionario = (
                    cod_filial_atual,
                    funcionario.strip().upper()
                )

                if funcionario_atual != chave_funcionario:
                    funcionario_atual = chave_funcionario
                    indices_funcionario_atual = []

                linhas.append({
                    "cod_empresa": cod_empresa,
                    "cod_filial": cod_filial_atual,
                    "data_abastecimento": data_abast,
                    "produto": produto,
                    "funcionario": funcionario,
                    "quantidade": quantidade,
                    "preco_unitario": preco,
                    "valor_total": valor,
                    "arquivo_origem": nome_arquivo,
                    "numero_abastecimentos": 0,
                })

                indices_funcionario_atual.append(len(linhas) - 1)

            if not linhas:
                flash("Nenhum dado válido encontrado.", "error")
                return redirect(url_for("rh.importar_abastecimentos"))

            # Se alguma filial do arquivo não existir na empresa atual,
            # cancela antes de apagar ou inserir dados.
            if filiais_nao_encontradas:
                flash(
                    "Importação cancelada. Filiais não encontradas para esta empresa: "
                    + ", ".join(sorted(filiais_nao_encontradas)),
                    "error"
                )
                return redirect(url_for("rh.importar_abastecimentos"))

            # ------------------------------------------
            # MES PREDOMINANTE
            # O arquivo e de um mes so. Datas soltas de outros meses
            # (linhas residuais do relatorio de origem) sao desprezadas:
            # importar todas faria o DELETE por mes apagar a carga inteira
            # de um mes por causa de meia duzia de linhas perdidas.
            # ------------------------------------------
            contagem_meses = Counter(
                (l["data_abastecimento"].year, l["data_abastecimento"].month)
                for l in linhas
            )

            (ano_pred, mes_pred), qtd_pred = contagem_meses.most_common(1)[0]

            confirmado = (
                request.form.get("confirmar_ano") == str(ano_pred)
                and request.form.get("confirmar_mes") == str(mes_pred)
            )

            if len(contagem_meses) > 1 and not confirmado:
                manter_tmp = True

                confirmacao = {
                    "token": token,
                    "nome_arquivo": nome_arquivo,
                    "ano": ano_pred,
                    "mes": mes_pred,
                    "competencia": f"{mes_pred:02d}/{ano_pred}",
                    "qtd_predominante": qtd_pred,
                    "qtd_ignoradas": len(linhas) - qtd_pred,
                    "outros_meses": [
                        {"competencia": f"{m:02d}/{a}", "linhas": q}
                        for (a, m), q in sorted(contagem_meses.items())
                        if (a, m) != (ano_pred, mes_pred)
                    ],
                }

                return render_template(
                    "importar_abastecimentos.html",
                    cod_empresa=cod_empresa,
                    nome_empresa=nome_empresa,
                    resumo=None,
                    confirmacao=confirmacao,
                    url_voltar=url_for("performances.menu_performance_abastecimentos"),
                    texto_voltar="\u2190 Voltar",
                )

            linhas = [
                l for l in linhas
                if (l["data_abastecimento"].year, l["data_abastecimento"].month)
                == (ano_pred, mes_pred)
            ]

            meses_importados = [(ano_pred, mes_pred)]

            cur.execute("""
                DELETE FROM abastecimentos
                WHERE cod_empresa = %s
                  AND EXTRACT(YEAR FROM data_abastecimento) = %s
                  AND EXTRACT(MONTH FROM data_abastecimento) = %s
            """, (cod_empresa, ano_pred, mes_pred))

            linhas_insert = [
                (
                    l["cod_empresa"],
                    l["cod_filial"],
                    l["data_abastecimento"],
                    l["produto"],
                    l["funcionario"],
                    l["quantidade"],
                    l["preco_unitario"],
                    l["valor_total"],
                    l["arquivo_origem"],
                    l["numero_abastecimentos"],
                )
                for l in linhas
            ]

            execute_batch(cur, """
                INSERT INTO abastecimentos (
                    cod_empresa,
                    cod_filial,
                    data_abastecimento,
                    produto,
                    funcionario,
                    quantidade,
                    preco_unitario,
                    valor_total,
                    arquivo_origem,
                    numero_abastecimentos
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, linhas_insert, page_size=500)

            conn.commit()

            resumo = {
                "arquivo": nome_arquivo,
                "linhas": len(linhas),
                "total_quantidade": float(sum(l["quantidade"] or 0 for l in linhas)),
                "total_valor": float(sum(l["valor_total"] or 0 for l in linhas)),
                "total_abastecimentos": int(sum(l["numero_abastecimentos"] or 0 for l in linhas)),
                "meses_importados": ", ".join([f"{mes:02d}/{ano}" for ano, mes in meses_importados]),
                "linhas_ignoradas": len(contagem_meses) > 1 and sum(
                    q for (a, m), q in contagem_meses.items()
                    if (a, m) != (ano_pred, mes_pred)
                ) or 0,
            }

            flash(f"{len(linhas)} registros importados com sucesso.", "success")

        except Exception as e:
            conn.rollback()
            flash(f"Erro ao importar: {e}", "error")

        finally:
            cur.close()
            conn.close()

            if not manter_tmp and caminho_tmp and os.path.exists(caminho_tmp):
                os.remove(caminho_tmp)

    return render_template(
        "importar_abastecimentos.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        resumo=resumo,
        confirmacao=None,
        url_voltar=url_for("performances.menu_performance_abastecimentos"),
        texto_voltar="← Voltar",
    )
# ------------------------------------------
# CONSULTAR ABASTECIMENTOS
# ------------------------------------------
def cod_filiais_abastecimentos_usuario(cur, cod_empresa):
    """Filiais que o usuário enxerga em Consultar Abastecimentos.

    Superusuário vê todas; os demais só as filiais em `usuarios_filiais` —
    mesma trava de Executar Vistorias. A consulta filtrava só por empresa,
    então quem tinha a permissão via todos os postos da rede.
    """
    if str(session.get("tipo_global") or "").strip().lower() == "superusuario":
        cur.execute("""
            SELECT cod_filial
            FROM filiais
            WHERE cod_empresa = %s
              AND ativo = TRUE
        """, (cod_empresa,))
        return None, {int(r["cod_filial"]) for r in cur.fetchall() or []}

    cur.execute("""
        SELECT cod_filial
        FROM usuarios_filiais
        WHERE id_usuario = %s
          AND cod_empresa = %s
          AND ativo = TRUE
    """, (session.get("id_usuario"), cod_empresa))
    return True, {int(r["cod_filial"]) for r in cur.fetchall() or []}


@rh_bp.route("/abastecimentos/consultar")
@permissao_obrigatoria(
    "PERFORMANCES",
    "CONSULTAR_ABASTECIMENTOS",
    redirecionar_para="performances.menu_performance_abastecimentos",
)
def consultar_abastecimentos():
    from psycopg2.extras import RealDictCursor
    from datetime import datetime
    from zoneinfo import ZoneInfo

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    hoje = datetime.now(ZoneInfo("America/Sao_Paulo")).date()

    if hoje.month == 1:
        mes_padrao = 12
        ano_padrao = hoje.year - 1
    else:
        mes_padrao = hoje.month - 1
        ano_padrao = hoje.year

    ano_sel = (request.args.get("ano") or str(ano_padrao)).strip()
    mes_sel = (request.args.get("mes") or str(mes_padrao)).strip()
    filial_sel = (request.args.get("cod_filial") or "").strip()
    ordem_sel = (request.args.get("ordem") or "qtd").strip()

    ordens_sql = {
        "qtd": "qtd_abastecimentos DESC",
        "dias": "dias_trabalhados DESC",
        "volume": "total_litros DESC",
        "valor": "total_valor DESC",
        "ticket": "ticket_medio DESC",
        "litros_abast": "litros_por_abastecimento DESC",
    }

    ordem_sql = ordens_sql.get(ordem_sel, "qtd_abastecimentos DESC")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        restrito, cod_filiais = cod_filiais_abastecimentos_usuario(cur, cod_empresa)
        sem_vinculo = bool(restrito) and not cod_filiais

        cur.execute("""
            SELECT DISTINCT
                a.cod_filial,
                COALESCE(f.nome_filial, 'Sem filial informada') AS nome_filial
            FROM abastecimentos a
            LEFT JOIN filiais f
              ON f.cod_empresa = a.cod_empresa
             AND f.cod_filial = a.cod_filial
            WHERE a.cod_empresa = %s
              AND (%s IS FALSE OR a.cod_filial = ANY(%s))
            ORDER BY a.cod_filial
        """, (cod_empresa, bool(restrito), sorted(cod_filiais)))
        filiais = cur.fetchall() or []

        filtros = ["a.cod_empresa = %s"]
        params = [cod_empresa]

        # A trava de filial vale no WHERE das tres consultas, nao so no combo:
        # o cod_filial vem da URL e seria trocado a mao.
        if restrito:
            filtros.append("a.cod_filial = ANY(%s)")
            params.append(sorted(cod_filiais))

            if filial_sel and int(filial_sel) not in cod_filiais:
                filial_sel = ""

        if ano_sel:
            filtros.append("EXTRACT(YEAR FROM a.data_abastecimento) = %s")
            params.append(int(ano_sel))

        if mes_sel:
            filtros.append("EXTRACT(MONTH FROM a.data_abastecimento) = %s")
            params.append(int(mes_sel))

        if filial_sel:
            filtros.append("a.cod_filial = %s")
            params.append(int(filial_sel))

        where_sql = " AND ".join(filtros)

        cur.execute(f"""
            SELECT
                COALESCE(a.cod_filial, 0) AS cod_filial,
                COALESCE(f.nome_filial, 'Sem filial informada') AS nome_filial,
                a.funcionario,
                COUNT(DISTINCT a.data_abastecimento) AS dias_trabalhados,
                COALESCE(SUM(a.numero_abastecimentos), 0) AS qtd_abastecimentos,
                COALESCE(SUM(a.quantidade), 0) AS total_litros,
                COALESCE(SUM(a.valor_total), 0) AS total_valor,
                CASE
                    WHEN COALESCE(SUM(a.numero_abastecimentos), 0) > 0
                    THEN COALESCE(SUM(a.valor_total), 0) / COALESCE(SUM(a.numero_abastecimentos), 0)
                    ELSE 0
                END AS ticket_medio,
                CASE
                    WHEN COALESCE(SUM(a.numero_abastecimentos), 0) > 0
                    THEN COALESCE(SUM(a.quantidade), 0) / COALESCE(SUM(a.numero_abastecimentos), 0)
                    ELSE 0
                END AS litros_por_abastecimento
            FROM abastecimentos a
            LEFT JOIN filiais f
              ON f.cod_empresa = a.cod_empresa
             AND f.cod_filial = a.cod_filial
            WHERE {where_sql}
            GROUP BY
                a.cod_filial,
                f.nome_filial,
                a.funcionario
            ORDER BY
                COALESCE(a.cod_filial, 0),
                {ordem_sql},
                a.funcionario
        """, params)

        linhas = cur.fetchall() or []

        heatmap = {}

        for l in linhas:
            cod = l["cod_filial"] or 0

            if cod not in heatmap:
                heatmap[cod] = {
                    "dias": {"min": l["dias_trabalhados"] or 0, "max": l["dias_trabalhados"] or 0},
                    "qtd": {"min": l["qtd_abastecimentos"] or 0, "max": l["qtd_abastecimentos"] or 0},
                    "litros": {"min": l["total_litros"] or 0, "max": l["total_litros"] or 0},
                    "valor": {"min": l["total_valor"] or 0, "max": l["total_valor"] or 0},
                    "ticket": {"min": l["ticket_medio"] or 0, "max": l["ticket_medio"] or 0},
                    "litros_abast": {"min": l["litros_por_abastecimento"] or 0, "max": l["litros_por_abastecimento"] or 0},
                }
            else:
                heatmap[cod]["dias"]["min"] = min(heatmap[cod]["dias"]["min"], l["dias_trabalhados"] or 0)
                heatmap[cod]["dias"]["max"] = max(heatmap[cod]["dias"]["max"], l["dias_trabalhados"] or 0)

                heatmap[cod]["qtd"]["min"] = min(heatmap[cod]["qtd"]["min"], l["qtd_abastecimentos"] or 0)
                heatmap[cod]["qtd"]["max"] = max(heatmap[cod]["qtd"]["max"], l["qtd_abastecimentos"] or 0)

                heatmap[cod]["litros"]["min"] = min(heatmap[cod]["litros"]["min"], l["total_litros"] or 0)
                heatmap[cod]["litros"]["max"] = max(heatmap[cod]["litros"]["max"], l["total_litros"] or 0)

                heatmap[cod]["valor"]["min"] = min(heatmap[cod]["valor"]["min"], l["total_valor"] or 0)
                heatmap[cod]["valor"]["max"] = max(heatmap[cod]["valor"]["max"], l["total_valor"] or 0)

                heatmap[cod]["ticket"]["min"] = min(heatmap[cod]["ticket"]["min"], l["ticket_medio"] or 0)
                heatmap[cod]["ticket"]["max"] = max(heatmap[cod]["ticket"]["max"], l["ticket_medio"] or 0)

                heatmap[cod]["litros_abast"]["min"] = min(heatmap[cod]["litros_abast"]["min"], l["litros_por_abastecimento"] or 0)
                heatmap[cod]["litros_abast"]["max"] = max(heatmap[cod]["litros_abast"]["max"], l["litros_por_abastecimento"] or 0)

        totais_filiais = {}

        for l in linhas:
            cod = l["cod_filial"] or 0

            if cod not in totais_filiais:
                totais_filiais[cod] = {
                    "dias_trabalhados": 0,
                    "qtd_abastecimentos": 0,
                    "total_litros": 0,
                    "total_valor": 0,
                    "ticket_medio": 0,
                    "litros_por_abastecimento": 0,
                }

            totais_filiais[cod]["qtd_abastecimentos"] += l["qtd_abastecimentos"] or 0
            totais_filiais[cod]["total_litros"] += l["total_litros"] or 0
            totais_filiais[cod]["total_valor"] += l["total_valor"] or 0

        # Dias com abastecimento na filial: datas distintas, nunca a soma
        # dos dias dos funcionarios (todos trabalham nos mesmos dias).
        cur.execute(f"""
            SELECT
                COALESCE(a.cod_filial, 0) AS cod_filial,
                COUNT(DISTINCT a.data_abastecimento) AS dias_trabalhados
            FROM abastecimentos a
            WHERE {where_sql}
            GROUP BY COALESCE(a.cod_filial, 0)
        """, params)

        for d in cur.fetchall() or []:
            if d["cod_filial"] in totais_filiais:
                totais_filiais[d["cod_filial"]]["dias_trabalhados"] = d["dias_trabalhados"] or 0

        for cod, t in totais_filiais.items():
            qtd = t["qtd_abastecimentos"] or 0
            if qtd > 0:
                t["ticket_medio"] = t["total_valor"] / qtd
                t["litros_por_abastecimento"] = t["total_litros"] / qtd

        cur.execute(f"""
            SELECT
                COUNT(DISTINCT a.data_abastecimento) AS dias_trabalhados,
                COALESCE(SUM(a.numero_abastecimentos), 0) AS qtd_abastecimentos,
                COALESCE(SUM(a.quantidade), 0) AS total_litros,
                COALESCE(SUM(a.valor_total), 0) AS total_valor,
                CASE
                    WHEN COALESCE(SUM(a.numero_abastecimentos), 0) > 0
                    THEN COALESCE(SUM(a.valor_total), 0) / COALESCE(SUM(a.numero_abastecimentos), 0)
                    ELSE 0
                END AS ticket_medio,
                CASE
                    WHEN COALESCE(SUM(a.numero_abastecimentos), 0) > 0
                    THEN COALESCE(SUM(a.quantidade), 0) / COALESCE(SUM(a.numero_abastecimentos), 0)
                    ELSE 0
                END AS litros_por_abastecimento
            FROM abastecimentos a
            WHERE {where_sql}
        """, params)

        totais = cur.fetchone() or {}

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_abastecimentos.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        ano_sel=ano_sel,
        mes_sel=mes_sel,
        filial_sel=filial_sel,
        ordem_sel=ordem_sel,
        filiais=filiais,
        sem_vinculo=sem_vinculo,
        linhas=linhas,
        totais=totais,
        heatmap=heatmap,
        totais_filiais=totais_filiais,
        url_voltar=url_for("performances.menu_performance_abastecimentos"),
        texto_voltar="← Voltar",
    )

# ------------------------------------------
# CONFIGURAÇÕES RH
# ------------------------------------------
@rh_bp.route("/configuracoes")
@permissao_obrigatoria(
    "RH",
    "CONFIGURACOES_RH",
    redirecionar_para="rh.menu_rh",
)
def configuracoes_rh():
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    return render_template(
        "menu_configuracoes_rh.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("rh.menu_rh"),
        texto_voltar="← Voltar",
    )

# ------------------------------------------
# FUNCIONÁRIOS
# ------------------------------------------
# Lotação = posto (filiais) OU unidade administrativa (Administrativo,
# Motoristas — `unidades_administrativas`, fora de `filiais` de propósito).
# Na tela e no formulário ela é a chave "F<cod_filial>" / "U<id>".
#
# O cadastro já nasce com lotação, cargo e data de admissão, e grava o
# movimento ADMISSAO na mesma transação. Nome, e-mail e matrícula se editam
# sempre; lotação, cargo e admissão só no DIA DO CADASTRO (fuso de Recife) —
# depois, só por movimentação.
# ------------------------------------------
SQL_LOTACAO_FUNCIONARIO = """
    CASE WHEN f.id_unidade_administrativa IS NOT NULL
         THEN 'U' || f.id_unidade_administrativa
         WHEN f.cod_filial IS NOT NULL THEN 'F' || f.cod_filial
         ELSE '' END
"""

# criado_em é gravado pelo now() do banco, em UTC.
SQL_PRIMEIRO_DIA = """
    ((f.criado_em AT TIME ZONE 'UTC' AT TIME ZONE 'America/Recife')::date
      = (now() AT TIME ZONE 'America/Recife')::date)
"""

SQL_FUNCIONARIOS_BASE = f"""
    SELECT
        f.id,
        f.matricula,
        f.nome,
        f.email,
        f.cod_filial,
        f.id_unidade_administrativa,
        {SQL_LOTACAO_FUNCIONARIO} AS lotacao,
        COALESCE(u.nome, fi.nome_filial) AS nome_filial,
        f.id_cargo,
        c.descricao AS cargo,
        f.data_admissao,
        f.data_demissao,
        f.ativo,
        {SQL_PRIMEIRO_DIA} AS primeiro_dia
    FROM funcionarios f
    LEFT JOIN filiais fi
      ON fi.cod_empresa = f.cod_empresa
     AND fi.cod_filial = f.cod_filial
    LEFT JOIN unidades_administrativas u
      ON u.id_unidade_administrativa = f.id_unidade_administrativa
    LEFT JOIN cargos c
      ON c.id = f.id_cargo
     AND c.cod_empresa = f.cod_empresa
"""


def _lotacoes_empresa(cur, cod_empresa):
    """Unidades administrativas primeiro (como em Fardamentos), depois os postos.
    O RH enxerga a empresa inteira: não recorta por usuarios_filiais."""
    cur.execute("""
        SELECT 'U' || id_unidade_administrativa AS chave, nome AS rotulo,
               'Unidades administrativas' AS grupo
          FROM unidades_administrativas
         WHERE cod_empresa = %s AND ativo
         ORDER BY ordem, nome
    """, (cod_empresa,))
    unidades = [dict(r) for r in cur.fetchall()]
    cur.execute("""
        SELECT 'F' || cod_filial AS chave,
               cod_filial || ' - ' || nome_filial AS rotulo,
               'Postos' AS grupo
          FROM filiais
         WHERE cod_empresa = %s AND ativo = TRUE
         ORDER BY cod_filial
    """, (cod_empresa,))
    return unidades + [dict(r) for r in cur.fetchall()]


def _ler_lotacao(chave, lotacoes):
    """'F4' -> (4, None); 'U1' -> (None, 1). Chave fora da lista -> None."""
    chave = (chave or "").strip().upper()
    if chave not in {l["chave"] for l in lotacoes}:
        return None
    numero = int(chave[1:])
    return (numero, None) if chave[0] == "F" else (None, numero)


def _cargo_valido(cur, cod_empresa, id_cargo):
    if not (id_cargo or "").strip().isdigit():
        return None
    cur.execute("SELECT id FROM cargos WHERE id = %s AND cod_empresa = %s AND ativo = TRUE",
                (int(id_cargo), cod_empresa))
    linha = cur.fetchone()
    return linha["id"] if linha else None


def _data_iso(texto):
    from datetime import date
    try:
        return date.fromisoformat((texto or "").strip())
    except ValueError:
        return None


def _cargos_empresa(cur, cod_empresa):
    cur.execute("""
        SELECT id, codigo, descricao
          FROM cargos
         WHERE cod_empresa = %s AND ativo = TRUE
         ORDER BY descricao
    """, (cod_empresa,))
    return cur.fetchall() or []


@rh_bp.route("/funcionarios", methods=["GET", "POST"])
@permissao_obrigatoria(
    "RH",
    "FUNCIONARIOS",
    redirecionar_para="rh.menu_rh",
)
def funcionarios():
    from psycopg2.extras import RealDictCursor
    from psycopg2 import errors

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    digitado = {}

    try:
        lotacoes = _lotacoes_empresa(cur, cod_empresa)
        cargos = _cargos_empresa(cur, cod_empresa)

        if request.method == "POST":
            digitado = request.form.to_dict()
            matricula = (request.form.get("matricula") or "").strip()
            nome = (request.form.get("nome") or "").strip()
            email = (request.form.get("email") or "").strip()
            lotacao = _ler_lotacao(request.form.get("lotacao"), lotacoes)
            id_cargo = _cargo_valido(cur, cod_empresa, request.form.get("id_cargo"))
            data_admissao = _data_iso(request.form.get("data_admissao"))

            erro = None
            if not nome:
                erro = "Informe o nome do funcionário."
            elif not lotacao:
                erro = "Escolha a filial (posto ou unidade administrativa)."
            elif not id_cargo:
                erro = "Escolha o cargo."
            elif not data_admissao:
                erro = "Informe a data de admissão."

            if not erro:
                cod_filial, id_unidade = lotacao
                try:
                    cur.execute("""
                        INSERT INTO funcionarios (
                            cod_empresa, matricula, nome, email,
                            cod_filial, id_unidade_administrativa,
                            id_cargo, data_admissao, ativo
                        )
                        VALUES (%s, NULLIF(%s, ''), %s, NULLIF(%s, ''), %s, %s, %s, %s, TRUE)
                        RETURNING id
                    """, (cod_empresa, matricula, nome, email,
                          cod_filial, id_unidade, id_cargo, data_admissao))
                    id_funcionario = cur.fetchone()["id"]

                    cur.execute("""
                        INSERT INTO funcionarios_movimentacoes (
                            cod_empresa, id_funcionario, tipo_movimento, data_movimento,
                            cod_filial_destino, id_unidade_destino, id_cargo_novo, observacao
                        )
                        VALUES (%s, %s, 'ADMISSAO', %s, %s, %s, %s, 'Cadastro do funcionário')
                    """, (cod_empresa, id_funcionario, data_admissao,
                          cod_filial, id_unidade, id_cargo))
                    conn.commit()
                    flash("Funcionário cadastrado com sucesso.", "success")
                    return redirect(url_for("rh.funcionarios"))
                except errors.UniqueViolation:
                    conn.rollback()
                    erro = f"A matrícula {matricula} já é de outro funcionário."

            flash(erro, "error")

        cur.execute(SQL_FUNCIONARIOS_BASE + """
            WHERE f.cod_empresa = %s
            ORDER BY f.ativo DESC, f.nome
        """, (cod_empresa,))
        funcionarios_lista = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar funcionários: {e}", "error")
        funcionarios_lista = []
        lotacoes = []
        cargos = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "funcionarios.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        funcionarios=funcionarios_lista,
        lotacoes=lotacoes,
        cargos=cargos,
        digitado=digitado,
        url_voltar=url_for("rh.funcionarios_menu"),
        texto_voltar="← Voltar",
    )


# ------------------------------------------
# EDITAR FUNCIONÁRIO
# Nome, e-mail e matrícula: sempre.
# Lotação, cargo e admissão: só no dia do cadastro (a trava é aqui, não só
# na tela). Depois, só por movimentação. Demissão e ativo: só movimentação.
# ------------------------------------------
@rh_bp.route("/funcionarios/<int:id_funcionario>/editar", methods=["POST"])
@permissao_obrigatoria(
    "RH",
    "FUNCIONARIOS",
    redirecionar_para="rh.menu_rh",
)
def editar_funcionario(id_funcionario):
    from psycopg2.extras import RealDictCursor
    from psycopg2 import errors

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    matricula = (request.form.get("matricula") or "").strip()
    nome = (request.form.get("nome") or "").strip()
    email = (request.form.get("email") or "").strip()

    if not nome:
        flash("Informe o nome do funcionário.", "error")
        return redirect(url_for("rh.funcionarios"))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute(SQL_FUNCIONARIOS_BASE + """
            WHERE f.id = %s AND f.cod_empresa = %s
            FOR UPDATE OF f
        """, (id_funcionario, cod_empresa))
        atual = cur.fetchone()
        if not atual:
            flash("Funcionário não encontrado.", "error")
            return redirect(url_for("rh.funcionarios"))

        cur.execute("""
            UPDATE funcionarios
               SET matricula = NULLIF(%s, ''),
                   nome = %s,
                   email = NULLIF(%s, ''),
                   atualizado_em = NOW()
             WHERE id = %s
               AND cod_empresa = %s
        """, (matricula, nome, email, id_funcionario, cod_empresa))

        # Campos do primeiro dia: só chegam no formulário quando a tela os
        # mostra; se chegarem fora do dia e diferentes, recusa.
        veio_lotacao = "lotacao" in request.form
        veio_cargo = "id_cargo" in request.form
        veio_admissao = "data_admissao" in request.form

        if veio_lotacao or veio_cargo or veio_admissao:
            lotacoes = _lotacoes_empresa(cur, cod_empresa)
            nova_lotacao = request.form.get("lotacao", atual["lotacao"]).strip().upper()
            novo_cargo = (request.form.get("id_cargo") or str(atual["id_cargo"] or "")).strip()
            nova_admissao = (request.form.get("data_admissao")
                             or (atual["data_admissao"].isoformat() if atual["data_admissao"] else ""))

            mudou = (nova_lotacao != atual["lotacao"]
                     or novo_cargo != str(atual["id_cargo"] or "")
                     or nova_admissao != (atual["data_admissao"].isoformat() if atual["data_admissao"] else ""))

            if mudou:
                if not atual["primeiro_dia"]:
                    conn.rollback()
                    flash("Filial, cargo e admissão só mudam no dia do cadastro. "
                          "Agora, use Cadastrar Movimentações.", "error")
                    return redirect(url_for("rh.funcionarios"))

                lotacao = _ler_lotacao(nova_lotacao, lotacoes)
                id_cargo = _cargo_valido(cur, cod_empresa, novo_cargo)
                data_admissao = _data_iso(nova_admissao)
                if not lotacao or not id_cargo or not data_admissao:
                    conn.rollback()
                    flash("Informe filial, cargo e data de admissão válidos.", "error")
                    return redirect(url_for("rh.funcionarios"))

                cur.execute("""
                    SELECT count(*) AS n FROM funcionarios_movimentacoes
                     WHERE id_funcionario = %s AND tipo_movimento <> 'ADMISSAO'
                """, (id_funcionario,))
                if cur.fetchone()["n"]:
                    conn.rollback()
                    flash("Este funcionário já tem movimentação depois da admissão: "
                          "corrija por Cadastrar Movimentações.", "error")
                    return redirect(url_for("rh.funcionarios"))

                cod_filial, id_unidade = lotacao
                cur.execute("""
                    UPDATE funcionarios
                       SET cod_filial = %s, id_unidade_administrativa = %s,
                           id_cargo = %s, data_admissao = %s, atualizado_em = NOW()
                     WHERE id = %s AND cod_empresa = %s
                """, (cod_filial, id_unidade, id_cargo, data_admissao,
                      id_funcionario, cod_empresa))
                # o movimento de admissão acompanha o cadastro
                cur.execute("""
                    UPDATE funcionarios_movimentacoes
                       SET data_movimento = %s, cod_filial_destino = %s,
                           id_unidade_destino = %s, id_cargo_novo = %s
                     WHERE id_funcionario = %s AND cod_empresa = %s
                       AND tipo_movimento = 'ADMISSAO'
                """, (data_admissao, cod_filial, id_unidade, id_cargo,
                      id_funcionario, cod_empresa))

        conn.commit()
        flash("Funcionário atualizado com sucesso.", "success")

    except errors.UniqueViolation:
        conn.rollback()
        flash(f"A matrícula {matricula} já é de outro funcionário.", "error")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao atualizar funcionário: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("rh.funcionarios"))


# ------------------------------------------
# MOVIMENTAÇÕES DE FUNCIONÁRIOS
# A admissão nasce no cadastro. Aqui ela só vale para quem ainda não tem
# data de admissão (cadastros antigos) — quem já tem fica recusado.
# ------------------------------------------
TIPOS_MOVIMENTO = {
    "ADMISSAO": "Admissão",
    "TRANSFERENCIA": "Transferência",
    "ALTERACAO_CARGO": "Alteração de cargo",
    "DEMISSAO": "Demissão",
}


@rh_bp.route("/funcionarios/movimentacoes", methods=["GET", "POST"])
@permissao_obrigatoria(
    "RH",
    "MOVIMENTACOES_FUNCIONARIOS",
    redirecionar_para="rh.menu_rh",
)
def movimentacoes_funcionarios():
    from psycopg2.extras import RealDictCursor

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        lotacoes = _lotacoes_empresa(cur, cod_empresa)
        cargos = _cargos_empresa(cur, cod_empresa)

        if request.method == "POST":
            id_funcionario = request.form.get("id_funcionario")
            tipo_movimento = (request.form.get("tipo_movimento") or "").strip().upper()
            data_movimento = _data_iso(request.form.get("data_movimento"))
            chave_destino = (request.form.get("lotacao_destino") or "").strip()
            destino = _ler_lotacao(chave_destino, lotacoes) if chave_destino else None
            id_cargo_novo = (_cargo_valido(cur, cod_empresa, request.form.get("id_cargo_novo"))
                             if request.form.get("id_cargo_novo") else None)
            observacao = (request.form.get("observacao") or "").strip()

            def recusar(msg):
                conn.rollback()
                flash(msg, "error")
                return redirect(url_for("rh.movimentacoes_funcionarios"))

            if not (id_funcionario or "").isdigit() or tipo_movimento not in TIPOS_MOVIMENTO \
                    or not data_movimento:
                return recusar("Informe funcionário, tipo de movimento e data.")
            if chave_destino and not destino:
                return recusar("Filial de destino inválida.")
            if request.form.get("id_cargo_novo") and not id_cargo_novo:
                return recusar("Cargo inválido.")

            cur.execute("""
                SELECT id, cod_filial, id_unidade_administrativa, id_cargo,
                       data_admissao, data_demissao, ativo
                  FROM funcionarios
                 WHERE id = %s AND cod_empresa = %s
                 FOR UPDATE
            """, (int(id_funcionario), cod_empresa))
            funcionario = cur.fetchone()
            if not funcionario:
                return recusar("Funcionário não encontrado.")

            origem_filial = funcionario["cod_filial"]
            origem_unidade = funcionario["id_unidade_administrativa"]
            id_cargo_anterior = funcionario["id_cargo"]

            # (filial destino, unidade destino, cargo novo)
            if tipo_movimento == "ADMISSAO":
                if funcionario["data_admissao"]:
                    return recusar(
                        "Este funcionário já tem data de admissão "
                        f"({funcionario['data_admissao'].strftime('%d/%m/%Y')}). "
                        "A admissão é feita no cadastro.")
                if not destino or not id_cargo_novo:
                    return recusar("Na admissão, informe filial e cargo.")
                dest_filial, dest_unidade = destino
                cargo_final = id_cargo_novo
            elif tipo_movimento == "TRANSFERENCIA":
                if not destino:
                    return recusar("Na transferência, informe a filial de destino.")
                dest_filial, dest_unidade = destino
                cargo_final = id_cargo_novo or id_cargo_anterior
            elif tipo_movimento == "ALTERACAO_CARGO":
                if not id_cargo_novo:
                    return recusar("Na alteração de cargo, informe o novo cargo.")
                dest_filial, dest_unidade = origem_filial, origem_unidade
                cargo_final = id_cargo_novo
            else:  # DEMISSAO
                dest_filial, dest_unidade, cargo_final = None, None, None

            cur.execute("""
                INSERT INTO funcionarios_movimentacoes (
                    cod_empresa, id_funcionario, tipo_movimento, data_movimento,
                    cod_filial_origem, id_unidade_origem,
                    cod_filial_destino, id_unidade_destino,
                    id_cargo_anterior, id_cargo_novo, observacao
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                cod_empresa, funcionario["id"], tipo_movimento, data_movimento,
                origem_filial, origem_unidade, dest_filial, dest_unidade,
                id_cargo_anterior, cargo_final, observacao,
            ))

            if tipo_movimento == "ADMISSAO":
                cur.execute("""
                    UPDATE funcionarios
                       SET cod_filial = %s, id_unidade_administrativa = %s,
                           id_cargo = %s, data_admissao = %s, data_demissao = NULL,
                           ativo = TRUE, atualizado_em = NOW()
                     WHERE id = %s
                """, (dest_filial, dest_unidade, cargo_final, data_movimento, funcionario["id"]))
            elif tipo_movimento in ("TRANSFERENCIA", "ALTERACAO_CARGO"):
                cur.execute("""
                    UPDATE funcionarios
                       SET cod_filial = %s, id_unidade_administrativa = %s,
                           id_cargo = %s, atualizado_em = NOW()
                     WHERE id = %s
                """, (dest_filial, dest_unidade, cargo_final, funcionario["id"]))
            else:
                cur.execute("""
                    UPDATE funcionarios
                       SET data_demissao = %s, ativo = FALSE, atualizado_em = NOW()
                     WHERE id = %s
                """, (data_movimento, funcionario["id"]))

            conn.commit()
            flash("Movimentação registrada com sucesso.", "success")
            return redirect(url_for("rh.movimentacoes_funcionarios"))

        cur.execute(SQL_FUNCIONARIOS_BASE + """
            WHERE f.cod_empresa = %s
            ORDER BY f.nome
        """, (cod_empresa,))
        funcionarios_lista = cur.fetchall() or []

        cur.execute("""
            SELECT
                m.id,
                m.tipo_movimento,
                m.data_movimento,
                m.observacao,
                f.nome AS funcionario,
                COALESCE(uo.nome, fo.nome_filial) AS filial_origem,
                COALESCE(ud.nome, fd.nome_filial) AS filial_destino,
                ca.descricao AS cargo_anterior,
                cn.descricao AS cargo_novo
            FROM funcionarios_movimentacoes m
            INNER JOIN funcionarios f
               ON f.id = m.id_funcionario
              AND f.cod_empresa = m.cod_empresa
            LEFT JOIN filiais fo
              ON fo.cod_empresa = m.cod_empresa
             AND fo.cod_filial = m.cod_filial_origem
            LEFT JOIN filiais fd
              ON fd.cod_empresa = m.cod_empresa
             AND fd.cod_filial = m.cod_filial_destino
            LEFT JOIN unidades_administrativas uo
              ON uo.id_unidade_administrativa = m.id_unidade_origem
            LEFT JOIN unidades_administrativas ud
              ON ud.id_unidade_administrativa = m.id_unidade_destino
            LEFT JOIN cargos ca
              ON ca.id = m.id_cargo_anterior
             AND ca.cod_empresa = m.cod_empresa
            LEFT JOIN cargos cn
              ON cn.id = m.id_cargo_novo
             AND cn.cod_empresa = m.cod_empresa
            WHERE m.cod_empresa = %s
            ORDER BY
                m.data_movimento DESC,
                m.id DESC
            LIMIT 100
        """, (cod_empresa,))
        movimentacoes = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar movimentações: {e}", "error")
        funcionarios_lista = []
        lotacoes = []
        cargos = []
        movimentacoes = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "movimentacoes_funcionarios.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        funcionarios=funcionarios_lista,
        lotacoes=lotacoes,
        cargos=cargos,
        movimentacoes=movimentacoes,
        url_voltar=url_for("rh.funcionarios_menu"),
        texto_voltar="← Voltar",
    )

# ------------------------------------------
# CONSULTAR FUNCIONÁRIOS
# ------------------------------------------
@rh_bp.route("/funcionarios/consultar")
@permissao_obrigatoria(
    "RH",
    "CONSULTAR_FUNCIONARIOS",
    redirecionar_para="rh.menu_rh",
)
def consultar_funcionarios():
    from psycopg2.extras import RealDictCursor

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    filial_sel = (request.args.get("cod_filial") or "").strip().upper()
    if filial_sel.isdigit():  # link antigo, só o número do posto
        filial_sel = "F" + filial_sel
    cargo_sel = (request.args.get("id_cargo") or "").strip()
    somente_ativos = (request.args.get("somente_ativos") or "S").strip().upper()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        lotacoes = _lotacoes_empresa(cur, cod_empresa)
        cargos = _cargos_empresa(cur, cod_empresa)

        filtros = ["f.cod_empresa = %s"]
        params = [cod_empresa]

        if filial_sel and _ler_lotacao(filial_sel, lotacoes):
            filtros.append(f"({SQL_LOTACAO_FUNCIONARIO}) = %s")
            params.append(filial_sel)

        if cargo_sel.isdigit():
            filtros.append("f.id_cargo = %s")
            params.append(int(cargo_sel))

        if somente_ativos == "S":
            filtros.append("f.ativo = TRUE")

        where_sql = " AND ".join(filtros)

        # unidades administrativas primeiro, depois os postos, sem lotação no fim
        cur.execute(SQL_FUNCIONARIOS_BASE + f"""
            WHERE {where_sql}
            ORDER BY
                CASE WHEN f.id_unidade_administrativa IS NOT NULL THEN 0
                     WHEN f.cod_filial IS NOT NULL THEN 1 ELSE 2 END,
                COALESCE(u.ordem, f.cod_filial),
                COALESCE(f.id_cargo, 999999),
                f.nome
        """, params)

        funcionarios = cur.fetchall() or []

        totais_filial = {}

        for f in funcionarios:
            chave = f["lotacao"] or "-"
            cargo = f["cargo"] or "Sem cargo informado"

            if chave not in totais_filial:
                totais_filial[chave] = {
                    "nome_filial": f["nome_filial"] or "Sem filial informada",
                    "total": 0,
                    "cargos": {}
                }

            totais_filial[chave]["total"] += 1
            totais_filial[chave]["cargos"][cargo] = (
                totais_filial[chave]["cargos"].get(cargo, 0) + 1
            )

    except Exception as e:
        flash(f"Erro ao consultar funcionários: {e}", "error")
        lotacoes = []
        cargos = []
        funcionarios = []
        totais_filial = {}

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_funcionarios.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        lotacoes=lotacoes,
        cargos=cargos,
        funcionarios=funcionarios,
        totais_filial=totais_filial,
        filial_sel=filial_sel,
        cargo_sel=cargo_sel,
        somente_ativos=somente_ativos,
        url_voltar=url_for("rh.funcionarios_menu"),
        texto_voltar="← Voltar",
    )


# ------------------------------------------
# CADASTRO DE FUNÇÕES
# Descrição livre (título + texto), sem vínculo com funcionário ou cargo.
# ------------------------------------------
@rh_bp.route("/funcoes", methods=["GET", "POST"])
@permissao_obrigatoria(
    "RH",
    "FUNCOES",
    redirecionar_para="rh.menu_rh",
)
def funcoes():
    from psycopg2.extras import RealDictCursor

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
            titulo = (request.form.get("titulo") or "").strip()
            descricao = (request.form.get("descricao") or "").strip()

            if not titulo or not descricao:
                flash("Informe título e descrição.", "error")
                return redirect(url_for("rh.funcoes"))

            cur.execute("""
                INSERT INTO rh_funcoes (cod_empresa, titulo, descricao, ativo)
                VALUES (%s, %s, %s, TRUE)
            """, (cod_empresa, titulo, descricao))

            conn.commit()
            flash("Função cadastrada com sucesso.", "success")
            return redirect(url_for("rh.funcoes"))

        cur.execute("""
            SELECT id, titulo, descricao, ativo
            FROM rh_funcoes
            WHERE cod_empresa = %s
            ORDER BY ativo DESC, titulo
        """, (cod_empresa,))
        funcoes_lista = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao processar funções: {e}", "error")
        funcoes_lista = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "funcoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        funcoes=funcoes_lista,
        url_voltar=url_for("rh.funcionarios_menu"),
        texto_voltar="← Voltar",
    )


# ------------------------------------------
# EDITAR FUNÇÃO
# ------------------------------------------
@rh_bp.route("/funcoes/<int:id_funcao>/editar", methods=["POST"])
@permissao_obrigatoria(
    "RH",
    "FUNCOES",
    redirecionar_para="rh.menu_rh",
)
def editar_funcao(id_funcao):
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    titulo = (request.form.get("titulo") or "").strip()
    descricao = (request.form.get("descricao") or "").strip()
    ativo = True if request.form.get("ativo") == "on" else False

    if not titulo or not descricao:
        flash("Informe título e descrição.", "error")
        return redirect(url_for("rh.funcoes"))

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            UPDATE rh_funcoes
            SET titulo = %s,
                descricao = %s,
                ativo = %s,
                atualizado_em = NOW()
            WHERE id = %s
              AND cod_empresa = %s
        """, (titulo, descricao, ativo, id_funcao, cod_empresa))

        conn.commit()
        flash("Função atualizada com sucesso.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao atualizar função: {e}", "error")

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("rh.funcoes"))


# ------------------------------------------
# CONSULTAR FUNÇÕES
# ------------------------------------------
@rh_bp.route("/funcoes/consultar")
@permissao_obrigatoria(
    "RH",
    "CONSULTAR_FUNCOES",
    redirecionar_para="rh.menu_rh",
)
def consultar_funcoes():
    from psycopg2.extras import RealDictCursor

    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    busca = (request.args.get("busca") or "").strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        filtros = ["cod_empresa = %s", "ativo = TRUE"]
        params = [cod_empresa]

        if busca:
            filtros.append("(titulo ILIKE %s OR descricao ILIKE %s)")
            params.append(f"%{busca}%")
            params.append(f"%{busca}%")

        where_sql = " AND ".join(filtros)

        cur.execute(f"""
            SELECT id, titulo, descricao
            FROM rh_funcoes
            WHERE {where_sql}
            ORDER BY titulo
        """, params)

        funcoes = cur.fetchall() or []

    except Exception as e:
        flash(f"Erro ao consultar funções: {e}", "error")
        funcoes = []

    finally:
        cur.close()
        conn.close()

    return render_template(
        "consultar_funcoes.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        funcoes=funcoes,
        busca=busca,
        url_voltar=url_for("rh.funcionarios_menu"),
        texto_voltar="← Voltar",
    )


# ------------------------------------------
# ESCALAS DE TRABALHO
# ------------------------------------------
DIAS_SEMANA_FORM = ["SEG", "TER", "QUA", "QUI", "SEX", "SAB", "DOM"]
NOMES_DIAS_SEMANA = {
    "SEG": "Segunda", "TER": "Terça", "QUA": "Quarta", "QUI": "Quinta",
    "SEX": "Sexta", "SAB": "Sábado", "DOM": "Domingo",
}


def _filiais_do_usuario(cur, id_usuario, cod_empresa):
    """Filiais que o usuário pode ver (todas, se superusuário)."""
    if session.get("tipo_global") == "superusuario":
        cur.execute("""
            SELECT cod_filial, nome_filial
            FROM filiais
            WHERE cod_empresa = %s AND ativo = TRUE
            ORDER BY cod_filial
        """, (cod_empresa,))
        return cur.fetchall() or []

    filiais_permitidas = [int(x) for x in usuario_filiais_ativas(id_usuario, cod_empresa)]
    if not filiais_permitidas:
        return []

    cur.execute("""
        SELECT cod_filial, nome_filial
        FROM filiais
        WHERE cod_empresa = %s AND ativo = TRUE AND cod_filial = ANY(%s)
        ORDER BY cod_filial
    """, (cod_empresa, filiais_permitidas))
    return cur.fetchall() or []


def _mes_ano_padrao():
    """Mês/ano padrão da tela de Escalas: do dia 20 em diante já mostra o
    mês seguinte (é quando, na prática, se prepara a escala do próximo
    mês), antes disso mostra o mês atual."""
    from datetime import date

    hoje = date.today()
    if hoje.day >= 20:
        if hoje.month == 12:
            return 1, hoje.year + 1
        return hoje.month + 1, hoje.year
    return hoje.month, hoje.year


@rh_bp.route("/escalas/menu")
def escalas_menu():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    if session.get("tipo_global") == "superusuario":
        pode_escalas = True
        pode_consultar_escalas = True
    else:
        pode_escalas = usuario_tem_permissao(id_usuario, cod_empresa, "RH", "ESCALAS")
        pode_consultar_escalas = usuario_tem_permissao(
            id_usuario, cod_empresa, "RH", "CONSULTAR_ESCALAS"
        )

    if not pode_escalas and not pode_consultar_escalas:
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("rh.menu_rh"))

    return render_template(
        "escalas_menu.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        pode_escalas=pode_escalas,
        pode_consultar_escalas=pode_consultar_escalas,
        url_voltar=url_for("rh.menu_rh"),
        texto_voltar="← Voltar",
    )


@rh_bp.route("/escalas", methods=["GET", "POST"])
@permissao_obrigatoria("RH", "ESCALAS", redirecionar_para="rh.menu_rh")
def escalas():
    from psycopg2.extras import RealDictCursor

    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            cod_filial = (request.form.get("cod_filial") or "").strip()
            mes = (request.form.get("mes") or "").strip()
            ano = (request.form.get("ano") or "").strip()

            if not cod_filial or not mes or not ano:
                flash("Escolha o posto e o mês/ano.", "error")
                return redirect(url_for("rh.escalas"))

            try:
                cur.execute("""
                    INSERT INTO escalas (cod_empresa, cod_filial, mes, ano)
                    VALUES (%s, %s, %s, %s)
                    RETURNING id
                """, (cod_empresa, int(cod_filial), int(mes), int(ano)))
                id_escala = cur.fetchone()["id"]
                conn.commit()
            except Exception:
                conn.rollback()
                cur.execute("""
                    SELECT id FROM escalas
                    WHERE cod_empresa = %s AND cod_filial = %s AND mes = %s AND ano = %s
                """, (cod_empresa, int(cod_filial), int(mes), int(ano)))
                existente = cur.fetchone()
                if not existente:
                    flash("Não foi possível criar a escala.", "error")
                    return redirect(url_for("rh.escalas", mes=mes, ano=ano))
                id_escala = existente["id"]
                flash("Essa escala já existia para esse posto/mês — abrindo para edição.", "success")

            return redirect(url_for("rh.escalas_editar", id_escala=id_escala))

        mes_padrao, ano_padrao = _mes_ano_padrao()
        try:
            mes = int(request.args.get("mes") or mes_padrao)
            ano = int(request.args.get("ano") or ano_padrao)
        except ValueError:
            mes, ano = mes_padrao, ano_padrao

        filiais = _filiais_do_usuario(cur, id_usuario, cod_empresa)
        cods_filiais = [f["cod_filial"] for f in filiais]

        cur.execute("""
            SELECT
                f.cod_filial, f.nome_filial,
                e.id AS id_escala, e.gerada_em,
                (
                    SELECT COUNT(*) FROM escalas_funcionarios ef
                    WHERE ef.id_escala = e.id AND COALESCE(ef.ativo, true) = true
                ) AS qtd_funcionarios
            FROM filiais f
            LEFT JOIN escalas e
                ON e.cod_empresa = f.cod_empresa
               AND e.cod_filial = f.cod_filial
               AND e.mes = %s AND e.ano = %s
               AND COALESCE(e.ativo, true) = true
            WHERE f.cod_empresa = %s
              AND f.ativo = TRUE
              AND f.cod_filial = ANY(%s)
            ORDER BY f.cod_filial
        """, (mes, ano, cod_empresa, cods_filiais))
        postos_mes = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao acessar escalas: {e}", "error")
        postos_mes = []
        mes, ano = _mes_ano_padrao()

    finally:
        cur.close()
        conn.close()

    mes_anterior, ano_anterior = (12, ano - 1) if mes == 1 else (mes - 1, ano)
    mes_seguinte, ano_seguinte = (1, ano + 1) if mes == 12 else (mes + 1, ano)

    return render_template(
        "escalas.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        postos_mes=postos_mes,
        mes=mes,
        ano=ano,
        mes_anterior=mes_anterior, ano_anterior=ano_anterior,
        mes_seguinte=mes_seguinte, ano_seguinte=ano_seguinte,
        url_voltar=url_for("rh.escalas_menu"),
        texto_voltar="← Voltar",
    )


@rh_bp.route("/escalas/<int:id_escala>/editar", methods=["GET", "POST"])
@permissao_obrigatoria("RH", "ESCALAS", redirecionar_para="rh.menu_rh")
def escalas_editar(id_escala):
    from psycopg2.extras import RealDictCursor
    import json

    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT e.id, e.mes, e.ano, e.cod_filial, e.horarios_funcionamento,
                   e.gerada_em, f.nome_filial
            FROM escalas e
            LEFT JOIN filiais f
                ON f.cod_empresa = e.cod_empresa AND f.cod_filial = e.cod_filial
            WHERE e.id = %s AND e.cod_empresa = %s
        """, (id_escala, cod_empresa))
        escala = cur.fetchone()

        if not escala:
            flash("Escala não encontrada.", "error")
            return redirect(url_for("rh.escalas"))

        if request.method == "POST":
            acao = request.form.get("acao")

            if acao == "salvar_horarios":
                horarios = {
                    dia: (request.form.get(f"horario_{dia}") or "").strip()
                    for dia in DIAS_SEMANA_FORM
                }
                cur.execute("""
                    UPDATE escalas
                    SET horarios_funcionamento = %s, atualizado_em = NOW()
                    WHERE id = %s AND cod_empresa = %s
                """, (json.dumps(horarios), id_escala, cod_empresa))
                conn.commit()
                flash("Horário de funcionamento salvo.", "success")

            elif acao == "adicionar_funcionario":
                nome = (request.form.get("nome") or "").strip()
                tipo_escala = (request.form.get("tipo_escala") or "").strip().upper()
                dias_aplicaveis = (request.form.get("dias_aplicaveis") or "TODOS").strip().upper()
                turno_inicio = (request.form.get("turno_inicio") or "").strip()
                turno_fim = (request.form.get("turno_fim") or "").strip()
                intervalo_inicio = (request.form.get("intervalo_inicio") or "").strip()
                intervalo_fim = (request.form.get("intervalo_fim") or "").strip()
                dias_folga_fixa = (request.form.get("dias_folga_fixa") or "").strip().upper()
                equipe_revezamento = (request.form.get("equipe_revezamento") or "").strip().upper()
                data_ancora = (request.form.get("data_ancora_equipe_a") or "").strip()
                regra_excecao = (request.form.get("regra_excecao") or "").strip()
                excecao_dias_folga = (request.form.get("excecao_dias_folga") or "").strip().upper()
                excecao_intervalo_semanas = (request.form.get("excecao_intervalo_semanas") or "").strip()
                excecao_data_referencia = (request.form.get("excecao_data_referencia") or "").strip()
                vigencia_inicio = (request.form.get("vigencia_inicio") or "").strip()
                vigencia_fim = (request.form.get("vigencia_fim") or "").strip()

                if not nome or tipo_escala not in ("5X2", "6X1", "12X36") or not turno_inicio or not turno_fim:
                    flash("Preencha nome, tipo de escala e o horário do turno.", "error")
                    return redirect(url_for("rh.escalas_editar", id_escala=id_escala))

                # ordem segue a sequência de inclusão (próxima coluna fica à
                # direita das já existentes), em vez de alfabética.
                cur.execute("""
                    SELECT COALESCE(MAX(ordem), 0) + 10 AS proxima_ordem
                    FROM escalas_funcionarios
                    WHERE id_escala = %s AND cod_empresa = %s
                """, (id_escala, cod_empresa))
                proxima_ordem = cur.fetchone()["proxima_ordem"]

                cur.execute("""
                    INSERT INTO escalas_funcionarios (
                        cod_empresa, id_escala, nome, tipo_escala, dias_aplicaveis,
                        turno_inicio, turno_fim, intervalo_inicio, intervalo_fim,
                        dias_folga_fixa, equipe_revezamento, data_ancora_equipe_a,
                        regra_excecao, excecao_dias_folga, excecao_intervalo_semanas,
                        excecao_data_referencia, ordem, vigencia_inicio, vigencia_fim
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    cod_empresa, id_escala, nome, tipo_escala, dias_aplicaveis,
                    turno_inicio, turno_fim,
                    intervalo_inicio or None, intervalo_fim or None,
                    dias_folga_fixa or None, equipe_revezamento or None,
                    data_ancora or None, regra_excecao or None,
                    excecao_dias_folga or None,
                    int(excecao_intervalo_semanas) if excecao_intervalo_semanas else None,
                    excecao_data_referencia or None,
                    proxima_ordem,
                    vigencia_inicio or None, vigencia_fim or None,
                ))
                conn.commit()
                flash(f"{nome} adicionado à escala.", "success")

            elif acao == "editar_funcionario":
                id_funcionario = (request.form.get("id_funcionario") or "").strip()
                dias_folga_fixa = (request.form.get("dias_folga_fixa") or "").strip().upper()
                excecao_dias_folga = (request.form.get("excecao_dias_folga") or "").strip().upper()
                excecao_intervalo_semanas = (request.form.get("excecao_intervalo_semanas") or "").strip()
                excecao_data_referencia = (request.form.get("excecao_data_referencia") or "").strip()
                vigencia_inicio = (request.form.get("vigencia_inicio") or "").strip()
                vigencia_fim = (request.form.get("vigencia_fim") or "").strip()

                cur.execute("""
                    UPDATE escalas_funcionarios
                    SET dias_folga_fixa = %s,
                        excecao_dias_folga = %s,
                        excecao_intervalo_semanas = %s,
                        excecao_data_referencia = %s,
                        vigencia_inicio = %s,
                        vigencia_fim = %s,
                        atualizado_em = NOW()
                    WHERE id = %s AND id_escala = %s AND cod_empresa = %s
                """, (
                    dias_folga_fixa or None,
                    excecao_dias_folga or None,
                    int(excecao_intervalo_semanas) if excecao_intervalo_semanas else None,
                    excecao_data_referencia or None,
                    vigencia_inicio or None, vigencia_fim or None,
                    id_funcionario, id_escala, cod_empresa,
                ))
                conn.commit()
                flash("Funcionário atualizado.", "success")

            return redirect(url_for("rh.escalas_editar", id_escala=id_escala))

        cur.execute("""
            SELECT id, nome, tipo_escala, dias_aplicaveis, turno_inicio, turno_fim,
                   intervalo_inicio, intervalo_fim, dias_folga_fixa,
                   equipe_revezamento, data_ancora_equipe_a, regra_excecao,
                   excecao_dias_folga, excecao_intervalo_semanas, excecao_data_referencia,
                   vigencia_inicio, vigencia_fim
            FROM escalas_funcionarios
            WHERE id_escala = %s AND cod_empresa = %s AND COALESCE(ativo, true) = true
            ORDER BY ordem, nome, dias_aplicaveis
        """, (id_escala, cod_empresa))
        funcionarios = cur.fetchall() or []

        horarios_funcionamento = escala["horarios_funcionamento"] or {}

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao editar escala: {e}", "error")
        return redirect(url_for("rh.escalas"))

    finally:
        cur.close()
        conn.close()

    return render_template(
        "escalas_editar.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        escala=escala,
        funcionarios=funcionarios,
        horarios_funcionamento=horarios_funcionamento,
        dias_semana=DIAS_SEMANA_FORM,
        nomes_dias_semana=NOMES_DIAS_SEMANA,
        url_voltar=url_for("rh.escalas", mes=escala["mes"], ano=escala["ano"]),
        texto_voltar="← Voltar",
    )


@rh_bp.route("/escalas/<int:id_escala>/funcionarios/<int:id_funcionario>/remover", methods=["POST"])
@permissao_obrigatoria("RH", "ESCALAS", redirecionar_para="rh.menu_rh")
def escalas_funcionario_remover(id_escala, id_funcionario):
    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        cur.execute("""
            UPDATE escalas_funcionarios
            SET ativo = FALSE, atualizado_em = NOW()
            WHERE id = %s AND id_escala = %s AND cod_empresa = %s
        """, (id_funcionario, id_escala, cod_empresa))
        conn.commit()
        flash("Funcionário removido da escala.", "success")
    except Exception as e:
        conn.rollback()
        flash(f"Erro ao remover funcionário: {e}", "error")
    finally:
        cur.close()
        conn.close()

    return redirect(url_for("rh.escalas_editar", id_escala=id_escala))


@rh_bp.route("/escalas/<int:id_escala>/gerar", methods=["POST"])
@permissao_obrigatoria("RH", "ESCALAS", redirecionar_para="rh.menu_rh")
def escalas_gerar(id_escala):
    from psycopg2.extras import RealDictCursor

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT id, mes, ano FROM escalas
            WHERE id = %s AND cod_empresa = %s
        """, (id_escala, cod_empresa))
        escala = cur.fetchone()

        if not escala:
            flash("Escala não encontrada.", "error")
            return redirect(url_for("rh.escalas"))

        cur.execute("""
            SELECT id, nome, tipo_escala, dias_aplicaveis, turno_inicio, turno_fim,
                   intervalo_inicio, intervalo_fim, dias_folga_fixa,
                   equipe_revezamento, data_ancora_equipe_a,
                   excecao_dias_folga, excecao_intervalo_semanas, excecao_data_referencia,
                   vigencia_inicio, vigencia_fim
            FROM escalas_funcionarios
            WHERE id_escala = %s AND cod_empresa = %s AND COALESCE(ativo, true) = true
        """, (id_escala, cod_empresa))
        funcionarios = cur.fetchall() or []

        if not funcionarios:
            flash("Adicione ao menos um funcionário antes de gerar a escala.", "error")
            return redirect(url_for("rh.escalas_editar", id_escala=id_escala))

        linhas = gerar_grade(funcionarios, escala["mes"], escala["ano"])

        # Mantém dias editados manualmente; substitui só o resto.
        cur.execute("""
            DELETE FROM escalas_dias
            WHERE id_escala = %s AND COALESCE(editado_manualmente, false) = false
        """, (id_escala,))

        for linha in linhas:
            cur.execute("""
                INSERT INTO escalas_dias (
                    cod_empresa, id_escala, id_escala_funcionario, data, folga, turno_texto
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (id_escala_funcionario, data) DO NOTHING
            """, (
                cod_empresa, id_escala, linha["id_escala_funcionario"],
                linha["data"], linha["folga"], linha["turno_texto"],
            ))

        cur.execute("""
            UPDATE escalas SET gerada_em = NOW(), atualizado_em = NOW()
            WHERE id = %s
        """, (id_escala,))

        conn.commit()
        flash("Escala do mês gerada.", "success")

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao gerar escala: {e}", "error")
        return redirect(url_for("rh.escalas_editar", id_escala=id_escala))

    finally:
        cur.close()
        conn.close()

    return redirect(url_for("rh.escalas_visual", id_escala=id_escala))


@rh_bp.route("/escalas/<int:id_escala>", methods=["GET"])
@permissao_obrigatoria("RH", "ESCALAS", redirecionar_para="rh.menu_rh")
def escalas_visual(id_escala):
    from psycopg2.extras import RealDictCursor
    from calendar import monthrange
    from datetime import date

    if "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        cur.execute("""
            SELECT e.id, e.mes, e.ano, e.cod_filial, e.horarios_funcionamento,
                   e.gerada_em, f.nome_filial
            FROM escalas e
            LEFT JOIN filiais f
                ON f.cod_empresa = e.cod_empresa AND f.cod_filial = e.cod_filial
            WHERE e.id = %s AND e.cod_empresa = %s
        """, (id_escala, cod_empresa))
        escala = cur.fetchone()

        if not escala:
            flash("Escala não encontrada.", "error")
            return redirect(url_for("rh.escalas"))

        cur.execute("""
            SELECT f.id AS id_funcionario, f.nome, f.ordem, f.equipe_revezamento
            FROM escalas_funcionarios f
            WHERE f.id_escala = %s AND f.cod_empresa = %s AND COALESCE(f.ativo, true) = true
            GROUP BY f.id, f.nome, f.ordem, f.equipe_revezamento
        """, (id_escala, cod_empresa))
        funcionarios_linhas = cur.fetchall() or []

        nomes_ordem = {}
        nomes_equipe = {}
        for linha in funcionarios_linhas:
            nome = linha["nome"]
            if nome not in nomes_ordem or linha["ordem"] < nomes_ordem[nome]:
                nomes_ordem[nome] = linha["ordem"]
            if linha["equipe_revezamento"]:
                nomes_equipe[nome] = linha["equipe_revezamento"].strip().upper()
        nomes = sorted(nomes_ordem, key=lambda n: (nomes_ordem[n], n))

        cur.execute("""
            SELECT d.id, d.data, d.folga, d.turno_texto, f.nome
            FROM escalas_dias d
            JOIN escalas_funcionarios f ON f.id = d.id_escala_funcionario
            WHERE d.id_escala = %s AND d.cod_empresa = %s
            ORDER BY d.data
        """, (id_escala, cod_empresa))
        celulas = cur.fetchall() or []

    except Exception as e:
        flash(f"Erro ao abrir escala: {e}", "error")
        return redirect(url_for("rh.escalas"))

    finally:
        cur.close()
        conn.close()

    grade = {}
    for celula in celulas:
        grade.setdefault(celula["data"], {})[celula["nome"]] = celula

    qtd_dias = monthrange(escala["ano"], escala["mes"])[1]
    dias_do_mes = [date(escala["ano"], escala["mes"], d) for d in range(1, qtd_dias + 1)]
    nomes_dias_abrev = {0: "SEG", 1: "TER", 2: "QUA", 3: "QUI", 4: "SEX", 5: "SAB", 6: "DOM"}

    linhas_grade = [
        {
            "data": dia,
            "dia_semana": nomes_dias_abrev[dia.weekday()],
            "celulas": grade.get(dia, {}),
        }
        for dia in dias_do_mes
    ]

    return render_template(
        "escalas_visual.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        escala=escala,
        nomes=nomes,
        nomes_equipe=nomes_equipe,
        linhas_grade=linhas_grade,
        url_voltar=url_for("rh.escalas", mes=escala["mes"], ano=escala["ano"]),
        texto_voltar="← Voltar",
    )


@rh_bp.route("/escalas/consultar", methods=["GET"])
@permissao_obrigatoria("RH", "CONSULTAR_ESCALAS", redirecionar_para="rh.menu_rh")
def escalas_consultar():
    from psycopg2.extras import RealDictCursor
    from calendar import monthrange
    from datetime import date

    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    id_usuario = session["id_usuario"]
    cod_empresa = str(session["cod_empresa"]).strip()
    nome_empresa = session.get("nome_empresa", "")

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        filiais = _filiais_do_usuario(cur, id_usuario, cod_empresa)

        mes_padrao, ano_padrao = _mes_ano_padrao()
        try:
            mes = int(request.args.get("mes") or mes_padrao)
            ano = int(request.args.get("ano") or ano_padrao)
        except ValueError:
            mes, ano = mes_padrao, ano_padrao

        cod_filial_param = request.args.get("cod_filial")
        if cod_filial_param:
            cod_filial = int(cod_filial_param)
        elif filiais:
            cod_filial = filiais[0]["cod_filial"]
        else:
            cod_filial = None

        escala = None
        nomes, nomes_equipe, linhas_grade = [], {}, []

        if cod_filial is not None:
            cur.execute("""
                SELECT e.id, e.mes, e.ano, e.cod_filial, e.gerada_em, f.nome_filial
                FROM escalas e
                LEFT JOIN filiais f
                    ON f.cod_empresa = e.cod_empresa AND f.cod_filial = e.cod_filial
                WHERE e.cod_empresa = %s AND e.cod_filial = %s
                  AND e.mes = %s AND e.ano = %s
                  AND COALESCE(e.ativo, true) = true
            """, (cod_empresa, cod_filial, mes, ano))
            escala = cur.fetchone()

            if escala and escala["gerada_em"]:
                cur.execute("""
                    SELECT f.id AS id_funcionario, f.nome, f.ordem, f.equipe_revezamento
                    FROM escalas_funcionarios f
                    WHERE f.id_escala = %s AND f.cod_empresa = %s AND COALESCE(f.ativo, true) = true
                    GROUP BY f.id, f.nome, f.ordem, f.equipe_revezamento
                """, (escala["id"], cod_empresa))
                funcionarios_linhas = cur.fetchall() or []

                nomes_ordem = {}
                for linha in funcionarios_linhas:
                    nome = linha["nome"]
                    if nome not in nomes_ordem or linha["ordem"] < nomes_ordem[nome]:
                        nomes_ordem[nome] = linha["ordem"]
                    if linha["equipe_revezamento"]:
                        nomes_equipe[nome] = linha["equipe_revezamento"].strip().upper()
                nomes = sorted(nomes_ordem, key=lambda n: (nomes_ordem[n], n))

                cur.execute("""
                    SELECT d.id, d.data, d.folga, d.turno_texto, f.nome
                    FROM escalas_dias d
                    JOIN escalas_funcionarios f ON f.id = d.id_escala_funcionario
                    WHERE d.id_escala = %s AND d.cod_empresa = %s
                    ORDER BY d.data
                """, (escala["id"], cod_empresa))
                celulas = cur.fetchall() or []

                grade = {}
                for celula in celulas:
                    grade.setdefault(celula["data"], {})[celula["nome"]] = celula

                qtd_dias = monthrange(ano, mes)[1]
                dias_do_mes = [date(ano, mes, d) for d in range(1, qtd_dias + 1)]
                nomes_dias_abrev = {0: "SEG", 1: "TER", 2: "QUA", 3: "QUI", 4: "SEX", 5: "SAB", 6: "DOM"}
                linhas_grade = [
                    {
                        "data": dia,
                        "dia_semana": nomes_dias_abrev[dia.weekday()],
                        "celulas": grade.get(dia, {}),
                    }
                    for dia in dias_do_mes
                ]

    except Exception as e:
        conn.rollback()
        flash(f"Erro ao consultar escalas: {e}", "error")
        filiais, mes, ano, cod_filial, escala = [], *_mes_ano_padrao(), None, None
        nomes, nomes_equipe, linhas_grade = [], {}, []

    finally:
        cur.close()
        conn.close()

    mes_anterior, ano_anterior = (12, ano - 1) if mes == 1 else (mes - 1, ano)
    mes_seguinte, ano_seguinte = (1, ano + 1) if mes == 12 else (mes + 1, ano)

    return render_template(
        "escalas_consultar.html",
        cod_empresa=cod_empresa,
        nome_empresa=nome_empresa,
        filiais=filiais,
        cod_filial=cod_filial,
        mes=mes, ano=ano,
        mes_anterior=mes_anterior, ano_anterior=ano_anterior,
        mes_seguinte=mes_seguinte, ano_seguinte=ano_seguinte,
        escala=escala,
        nomes=nomes,
        nomes_equipe=nomes_equipe,
        linhas_grade=linhas_grade,
        url_voltar=url_for("rh.escalas_menu"),
        texto_voltar="← Voltar",
    )


@rh_bp.route("/escalas/dias/<int:id_dia>/editar", methods=["POST"])
@permissao_obrigatoria("RH", "ESCALAS", redirecionar_para="rh.menu_rh")
def escalas_dia_editar(id_dia):
    if "cod_empresa" not in session:
        return jsonify({"ok": False, "erro": "Sessão expirada."}), 401

    cod_empresa = str(session["cod_empresa"]).strip()
    valor = (request.form.get("valor") or "").strip()

    conn = get_connection()
    cur = conn.cursor()

    try:
        if valor.upper() == "FOLGA":
            cur.execute("""
                UPDATE escalas_dias
                SET folga = TRUE, turno_texto = NULL,
                    editado_manualmente = TRUE, atualizado_em = NOW()
                WHERE id = %s AND cod_empresa = %s
            """, (id_dia, cod_empresa))
        else:
            cur.execute("""
                UPDATE escalas_dias
                SET folga = FALSE, turno_texto = %s,
                    editado_manualmente = TRUE, atualizado_em = NOW()
                WHERE id = %s AND cod_empresa = %s
            """, (valor, id_dia, cod_empresa))
        conn.commit()
        return jsonify({"ok": True, "valor": valor})
    except Exception as e:
        conn.rollback()
        return jsonify({"ok": False, "erro": str(e)}), 400
    finally:
        cur.close()
        conn.close()


# Fardamentos mora em arquivo próprio, nas mesmas rotas do blueprint de RH.
from routes import rh_fardamentos_routes  # noqa: E402,F401
