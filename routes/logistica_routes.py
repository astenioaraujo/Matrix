"""Módulo Logística — montagem de carregamentos.

Cadastros (Configurações de Logística): carretas, cavalos e motoristas.
A distribuidora é o cadastro de Operações (fornecedores_combustiveis) e o
preço sugerido na composição sai de precos_compra — a mesma rotina de
Operações → Informar Preço de Compra.
"""
import io
import os
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from flask import Blueprint, render_template, session, redirect, url_for, flash, request
from psycopg2.extras import RealDictCursor

from db import get_connection
from security_helpers import permissao_obrigatoria, usuario_tem_permissao
from services.alteracoes_carregamento_service import alteracoes, fotografar, registrar
from services.compras_da_logistica_service import descarregos_dos_carregamentos
from services.estagio_descarregos_service import (
    ESTAGIO_FINALIZADO,
    descarregos_por_id,
    estagio_dos_descarregos,
    estagios_permitidos,
    fora_do_estagio,
    sincronizar_estagios,
)
from services.imagem import preparar_foto_reduzida, reduzir_imagem_colada, reduzir_logo
from services.pdf_reducao import preparar_pdf_reduzido
from services.supabase_storage import (
    upload_arquivo as storage_upload,
    url_publica as storage_url,
    deletar_arquivo as storage_deletar,
)

logistica_bp = Blueprint("logistica", __name__, url_prefix="/logistica")

QTD_TANQUES = 12
COLUNAS_TANQUES = [f"tanque_{i:02d}" for i in range(1, QTD_TANQUES + 1)]


def _hoje_br():
    return datetime.now(ZoneInfo("America/Recife")).date()


def _empresa():
    return str(session["cod_empresa"]).strip()


def _pode(opcao):
    if session.get("tipo_global") == "superusuario":
        return True
    return usuario_tem_permissao(session["id_usuario"], _empresa(), "LOGISTICA", opcao)


def _decimal_br(texto):
    """'1.234,56' → Decimal('1234.56'). Vazio → 0. Inválido → None."""
    texto = (texto or "").strip()
    if not texto:
        return Decimal("0")
    if "," in texto:
        texto = texto.replace(".", "").replace(",", ".")
    try:
        return Decimal(texto)
    except InvalidOperation:
        return None


def _inteiro(texto):
    texto = (texto or "").strip().replace(".", "")
    if not texto:
        return None
    try:
        return int(texto)
    except ValueError:
        return None


# ------------------------------------------------------------------
# MENU
# ------------------------------------------------------------------

@logistica_bp.route("/")
@permissao_obrigatoria("LOGISTICA", "MENU")
def menu_logistica():
    pode = {
        "DESPESAS": _pode_despesas_algum(),
        # botão Carregamentos: abre com Montar Carregamentos ou Informar Preço de Compra
        "CARREGAMENTOS": (_pode("CARREGAMENTOS") or _pode("ACOMPANHAR_CARREGAMENTOS")
                          or _pode("PAGAR_CARREGAMENTOS") or _pode_preco_compra()),
        "CONFIGURACOES": _pode("CONFIGURACOES"),
    }
    return render_template(
        "logistica/menu.html",
        nome_empresa=session.get("nome_empresa", ""),
        pode=pode,
        url_voltar=url_for("sistema.selecionar_sistema"),
    )


def _pode_preco_compra():
    """Informar Preço de Compra é a tela de Operações, com a permissão de lá."""
    return session.get("tipo_global") == "superusuario" or usuario_tem_permissao(
        session["id_usuario"], _empresa(), "OPERACOES", "INFORMAR_PRECO_COMPRA"
    )


@logistica_bp.route("/carregamentos/menu")
@permissao_obrigatoria("LOGISTICA", "MENU")
def menu_carregamentos():
    """Submenu Carregamentos: Montar, Acompanhar e Informar Preço de Compra.
    Abre com qualquer uma das três."""
    pode = {"CARREGAMENTOS": _pode("CARREGAMENTOS"),
            "ACOMPANHAR": _pode("ACOMPANHAR_CARREGAMENTOS"),
            "IMPRIMIR": _pode_imprimir(),
            "PAGAR": _pode("PAGAR_CARREGAMENTOS"),
            "PRECO_COMPRA": _pode_preco_compra()}
    if not any(pode.values()):
        flash("Você não tem acesso a Carregamentos.", "error")
        return redirect(url_for("logistica.menu_logistica"))
    return render_template(
        "logistica/menu_carregamentos.html",
        nome_empresa=session.get("nome_empresa", ""),
        pode=pode,
        url_voltar=url_for("logistica.menu_logistica"),
    )


@logistica_bp.route("/configuracoes")
@permissao_obrigatoria("LOGISTICA", "CONFIGURACOES", redirecionar_para="logistica.menu_logistica")
def configuracoes():
    return render_template(
        "logistica/configuracoes.html",
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("logistica.menu_logistica"),
    )


# ------------------------------------------------------------------
# CARRETAS
# ------------------------------------------------------------------

@logistica_bp.route("/configuracoes/carretas", methods=["GET", "POST"])
@permissao_obrigatoria("LOGISTICA", "CONFIGURACOES", redirecionar_para="logistica.menu_logistica")
def carretas():
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            id_carreta = _inteiro(request.form.get("id_carreta"))
            placa = (request.form.get("placa") or "").strip().upper()
            ativo = request.form.get("ativo") == "on"
            tanques = [_inteiro(request.form.get(c)) for c in COLUNAS_TANQUES]

            if not placa:
                flash("Informe a placa da carreta.", "error")
                return redirect(url_for("logistica.carretas"))
            if not any(tanques):
                flash("Informe a capacidade de pelo menos um tanque.", "error")
                return redirect(url_for("logistica.carretas"))

            sets = ", ".join(f"{c} = %s" for c in COLUNAS_TANQUES)
            if id_carreta:
                cur.execute(f"""
                    UPDATE logistica_carretas
                    SET placa = %s, {sets}, ativo = %s, atualizado_em = NOW()
                    WHERE id_carreta = %s AND cod_empresa = %s
                """, [placa, *tanques, ativo, id_carreta, cod_empresa])
            else:
                colunas = ", ".join(COLUNAS_TANQUES)
                marcas = ", ".join(["%s"] * QTD_TANQUES)
                cur.execute(f"""
                    INSERT INTO logistica_carretas (cod_empresa, placa, {colunas}, ativo)
                    VALUES (%s, %s, {marcas}, %s)
                """, [cod_empresa, placa, *tanques, ativo])

            conn.commit()
            flash(f"Carreta {placa} salva.", "success")
            return redirect(url_for("logistica.carretas"))

        cur.execute("""
            SELECT *
            FROM logistica_carretas
            WHERE cod_empresa = %s
            ORDER BY ativo DESC, placa
        """, (cod_empresa,))
        lista = cur.fetchall() or []

    except Exception as e:
        conn.rollback()
        if "uq_logistica_carretas_placa" in str(e):
            flash("Já existe uma carreta com essa placa.", "error")
        else:
            flash(f"Erro ao salvar carreta: {e}", "error")
        return redirect(url_for("logistica.carretas"))
    finally:
        cur.close()
        conn.close()

    for c in lista:
        c["capacidade_total"] = sum(c[t] or 0 for t in COLUNAS_TANQUES)
        c["qtd_tanques"] = sum(1 for t in COLUNAS_TANQUES if c[t])

    return render_template(
        "logistica/carretas.html",
        nome_empresa=session.get("nome_empresa", ""),
        carretas=lista,
        colunas_tanques=COLUNAS_TANQUES,
        url_voltar=url_for("logistica.configuracoes"),
    )


# ------------------------------------------------------------------
# CAVALOS E MOTORISTAS — mesmo template, dirigido pela especificação
# ------------------------------------------------------------------

CADASTROS_SIMPLES = {
    "cavalos": {
        "tabela": "logistica_cavalos",
        "pk": "id_cavalo",
        "titulo": "Cavalos",
        "singular": "cavalo",
        "campos": [
            {"nome": "placa", "rotulo": "Placa", "obrigatorio": True, "maiusculo": True},
        ],
        "ordem": "placa",
        "unico": "uq_logistica_cavalos_placa",
    },
    "motoristas": {
        "tabela": "logistica_motoristas",
        "pk": "id_motorista",
        "titulo": "Motoristas",
        "singular": "motorista",
        "campos": [
            {"nome": "nome", "rotulo": "Nome", "obrigatorio": True},
            {"nome": "cpf", "rotulo": "CPF", "cpf": True},
        ],
        "ordem": "nome",
    },
    "transportadoras": {
        "tabela": "logistica_transportadoras",
        "pk": "id_transportadora",
        "titulo": "Transportadoras",
        "singular": "transportadora",
        "feminino": True,
        "campos": [
            {"nome": "nome_curto", "rotulo": "Nome curto", "obrigatorio": True, "largura": "150px"},
            {"nome": "nome", "rotulo": "Nome completo", "obrigatorio": True},
            {"nome": "cnpj", "rotulo": "CNPJ", "obrigatorio": True, "cnpj": True, "largura": "185px"},
        ],
        "ordem": "nome_curto",
        "unico": "uq_logistica_transportadoras_cnpj",
        "unico_rotulo": "esse CNPJ",
        "logo": True,
    },
}


BUCKET_LOGOS = "logistica-logos"
TAMANHO_MAXIMO_LOGO_MB = 10     # na entrada; o que se grava é a versão reduzida


def _formatar_cnpj(texto):
    digitos = "".join(ch for ch in (texto or "") if ch.isdigit())
    if len(digitos) != 14:
        return None
    return f"{digitos[:2]}.{digitos[2:5]}.{digitos[5:8]}/{digitos[8:12]}-{digitos[12:]}"


def _cnpj_confere(texto):
    """Dígitos verificadores do CNPJ. Só avisa na tela, não barra a gravação."""
    numeros = [int(ch) for ch in (texto or "") if ch.isdigit()]
    if len(numeros) != 14:
        return False
    for tamanho in (12, 13):
        pesos = [(tamanho - 1 - i) % 8 + 2 for i in range(tamanho)]
        resto = sum(n * p for n, p in zip(numeros, pesos)) % 11
        if numeros[tamanho] != (0 if resto < 2 else 11 - resto):
            return False
    return True


def _formatar_cpf(texto):
    digitos = "".join(ch for ch in (texto or "") if ch.isdigit())
    if len(digitos) != 11:
        return None
    return f"{digitos[:3]}.{digitos[3:6]}.{digitos[6:9]}-{digitos[9:]}"


@logistica_bp.route("/configuracoes/<cadastro>", methods=["GET", "POST"])
@permissao_obrigatoria("LOGISTICA", "CONFIGURACOES", redirecionar_para="logistica.menu_logistica")
def cadastro_simples(cadastro):
    spec = CADASTROS_SIMPLES.get(cadastro)
    if not spec:
        return redirect(url_for("logistica.configuracoes"))

    cod_empresa = _empresa()
    tabela, pk = spec["tabela"], spec["pk"]
    logo_novo = None                # subiu ao Storage e ainda não foi confirmado no banco
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        if request.method == "POST":
            id_registro = _inteiro(request.form.get("id"))
            ativo = request.form.get("ativo") == "on"
            valores = []
            for campo in spec["campos"]:
                valor = (request.form.get(campo["nome"]) or "").strip()
                if campo.get("maiusculo"):
                    valor = valor.upper()
                if campo.get("cpf") and valor:
                    formatado = _formatar_cpf(valor)
                    if not formatado:
                        flash("CPF inválido: precisa ter 11 dígitos.", "error")
                        return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))
                    valor = formatado
                if campo.get("cnpj") and valor:
                    valor = _formatar_cnpj(valor)
                    if not valor:
                        flash("CNPJ inválido: precisa ter 14 dígitos.", "error")
                        return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))
                if campo.get("obrigatorio") and not valor:
                    flash(f"Informe o campo {campo['rotulo']}.", "error")
                    return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))
                valores.append(valor or None)

            nomes = [c["nome"] for c in spec["campos"]]

            logo_antigo, logo_reduzido = None, None
            if spec.get("logo"):
                arquivo = request.files.get("logo")
                remover = bool(request.form.get("remover_logo"))
                if arquivo and arquivo.filename and not remover:
                    limite = TAMANHO_MAXIMO_LOGO_MB * 1024 * 1024
                    dados = arquivo.read(limite + 1)
                    if len(dados) > limite:
                        flash(f"Logo muito grande: até {TAMANHO_MAXIMO_LOGO_MB} MB.", "error")
                        return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))
                    logo_reduzido = reduzir_logo(dados)
                    if not logo_reduzido:
                        flash("Não consegui abrir o logo. Use uma imagem PNG, JPG ou WEBP.", "error")
                        return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))
                if id_registro and (logo_reduzido or remover):
                    cur.execute(f"SELECT logo FROM {tabela} WHERE {pk} = %s AND cod_empresa = %s FOR UPDATE",
                                (id_registro, cod_empresa))
                    atual = cur.fetchone()
                    if not atual:
                        flash("Registro não encontrado.", "error")
                        return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))
                    logo_antigo = atual["logo"]
                if logo_reduzido:
                    logo_novo = storage_upload(io.BytesIO(logo_reduzido[0]), "logo" + logo_reduzido[1],
                                               cod_empresa, bucket=BUCKET_LOGOS)
                if logo_reduzido or remover:
                    nomes.append("logo")
                    valores.append(logo_novo)

            if id_registro:
                sets = ", ".join(f"{n} = %s" for n in nomes)
                cur.execute(f"""
                    UPDATE {tabela}
                    SET {sets}, ativo = %s, atualizado_em = NOW()
                    WHERE {pk} = %s AND cod_empresa = %s
                """, [*valores, ativo, id_registro, cod_empresa])
            else:
                cur.execute(f"""
                    INSERT INTO {tabela} (cod_empresa, {", ".join(nomes)}, ativo)
                    VALUES (%s, {", ".join(["%s"] * len(nomes))}, %s)
                """, [cod_empresa, *valores, ativo])

            conn.commit()
            logo_novo = None
            if logo_antigo:
                storage_deletar(logo_antigo, bucket=BUCKET_LOGOS)
            flash(f"{spec['singular'].capitalize()} {'salva' if spec.get('feminino') else 'salvo'}.", "success")
            return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))

        cur.execute(f"""
            SELECT {pk} AS id, *
            FROM {tabela}
            WHERE cod_empresa = %s
            ORDER BY ativo DESC, {spec['ordem']}
        """, (cod_empresa,))
        lista = cur.fetchall() or []
        for r in lista:
            r["cnpj_nao_confere"] = bool(r.get("cnpj")) and not _cnpj_confere(r["cnpj"])
            r["logo_url"] = storage_url(r["logo"], bucket=BUCKET_LOGOS) if r.get("logo") else ""

    except Exception as e:
        conn.rollback()
        if logo_novo:
            storage_deletar(logo_novo, bucket=BUCKET_LOGOS)
        if spec.get("unico") and spec["unico"] in str(e):
            flash(f"Já existe {'uma' if spec.get('feminino') else 'um'} {spec['singular']} "
                  f"com {spec.get('unico_rotulo', 'essa placa')}.", "error")
        else:
            flash(f"Erro ao salvar: {e}", "error")
        return redirect(url_for("logistica.cadastro_simples", cadastro=cadastro))
    finally:
        cur.close()
        conn.close()

    return render_template(
        "logistica/cadastro_simples.html",
        nome_empresa=session.get("nome_empresa", ""),
        spec=spec,
        cadastro=cadastro,
        registros=lista,
        url_voltar=url_for("logistica.configuracoes"),
    )


@logistica_bp.route("/configuracoes/<cadastro>/excluir/<int:id_registro>", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "CONFIGURACOES", redirecionar_para="logistica.menu_logistica")
def excluir_cadastro(cadastro, id_registro):
    if cadastro == "carretas":
        tabela, pk, destino = "logistica_carretas", "id_carreta", url_for("logistica.carretas")
    elif cadastro in CADASTROS_SIMPLES:
        spec = CADASTROS_SIMPLES[cadastro]
        tabela, pk = spec["tabela"], spec["pk"]
        destino = url_for("logistica.cadastro_simples", cadastro=cadastro)
    else:
        return redirect(url_for("logistica.configuracoes"))

    conn = get_connection()
    cur = conn.cursor()
    try:
        tem_logo = CADASTROS_SIMPLES.get(cadastro, {}).get("logo")
        cur.execute(f"DELETE FROM {tabela} WHERE {pk} = %s AND cod_empresa = %s"
                    + (" RETURNING logo" if tem_logo else ""),
                    (id_registro, _empresa()))
        apagado = cur.fetchone() if tem_logo else None
        conn.commit()
        if apagado and apagado[0]:
            storage_deletar(apagado[0], bucket=BUCKET_LOGOS)
        flash("Registro excluído." if cur.rowcount else "Registro não encontrado.",
              "success" if cur.rowcount else "error")
    except Exception as e:
        conn.rollback()
        if "foreign key" in str(e).lower():
            # já usado em carregamento: histórico não se apaga
            flash("Este registro já foi usado em carregamento. Desmarque Ativo em vez de excluir.", "error")
        else:
            flash(f"Erro ao excluir: {e}", "error")
    finally:
        cur.close()
        conn.close()
    return redirect(destino)


# ------------------------------------------------------------------
# CÓDIGOS DOS POSTOS NAS DISTRIBUIDORAS
# ------------------------------------------------------------------

def _codigos_postos(cur, cod_empresa):
    """{id_fornecedor: {cod_filial: codigo}} — o que a composição do
    carregamento preenche sozinha ao escolher o posto."""
    cur.execute("""
        SELECT id_fornecedor, cod_filial, codigo
        FROM logistica_codigos_postos
        WHERE cod_empresa = %s
    """, (cod_empresa,))
    mapa = {}
    for r in cur.fetchall():
        mapa.setdefault(str(r["id_fornecedor"]), {})[str(r["cod_filial"])] = r["codigo"]
    return mapa


@logistica_bp.route("/configuracoes/codigos-postos", methods=["GET", "POST"])
@permissao_obrigatoria("LOGISTICA", "CONFIGURACOES", redirecionar_para="logistica.menu_logistica")
def codigos_postos():
    """Escolhe a distribuidora e digita o código de cada posto. O Salvar grava
    a distribuidora inteira; campo vazio apaga o código daquele posto."""
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT id_fornecedor AS id, nome_fornecedor AS nome
            FROM fornecedores_combustiveis
            WHERE cod_empresa = %s AND COALESCE(ativo, true)
            ORDER BY nome_fornecedor
        """, (cod_empresa,))
        distribuidoras = cur.fetchall() or []
        ids_validos = {d["id"] for d in distribuidoras}

        cur.execute("""
            SELECT cod_filial, nome_filial, cnpj
            FROM filiais
            WHERE cod_empresa = %s AND ativo
            ORDER BY cod_filial
        """, (cod_empresa,))
        postos = cur.fetchall() or []

        id_fornecedor = _inteiro(request.values.get("distribuidora"))
        if id_fornecedor not in ids_validos:
            id_fornecedor = None

        if request.method == "POST":
            if not id_fornecedor:
                flash("Escolha a distribuidora.", "error")
                return redirect(url_for("logistica.codigos_postos"))
            gravados = apagados = 0
            for p in postos:
                campo = f"codigo_{p['cod_filial']}"
                if campo not in request.form:
                    continue  # posto que não veio no formulário fica como está
                codigo = (request.form.get(campo) or "").strip().upper()
                if codigo:
                    cur.execute("""
                        INSERT INTO logistica_codigos_postos
                            (cod_empresa, id_fornecedor, cod_filial, codigo)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (cod_empresa, id_fornecedor, cod_filial)
                        DO UPDATE SET codigo = EXCLUDED.codigo, atualizado_em = NOW()
                        WHERE logistica_codigos_postos.codigo IS DISTINCT FROM EXCLUDED.codigo
                    """, (cod_empresa, id_fornecedor, p["cod_filial"], codigo))
                    gravados += cur.rowcount
                else:
                    cur.execute("""
                        DELETE FROM logistica_codigos_postos
                        WHERE cod_empresa = %s AND id_fornecedor = %s AND cod_filial = %s
                    """, (cod_empresa, id_fornecedor, p["cod_filial"]))
                    apagados += cur.rowcount
            conn.commit()
            partes = []
            if gravados:
                partes.append(f"{gravados} código(s) gravado(s)")
            if apagados:
                partes.append(f"{apagados} apagado(s)")
            flash(", ".join(partes).capitalize() + "." if partes else "Nada mudou.", "success")
            return redirect(url_for("logistica.codigos_postos", distribuidora=id_fornecedor))

        codigos = _codigos_postos(cur, cod_empresa).get(str(id_fornecedor), {}) if id_fornecedor else {}
    finally:
        cur.close()
        conn.close()

    # mesmo código em dois postos da mesma distribuidora: quase sempre erro de digitação
    contagem = {}
    for c in codigos.values():
        contagem[c] = contagem.get(c, 0) + 1
    repetidos = {c for c, n in contagem.items() if n > 1}

    linhas = [{
        "cod": p["cod_filial"], "nome": p["nome_filial"], "cnpj": p["cnpj"] or "",
        "codigo": codigos.get(str(p["cod_filial"]), ""),
    } for p in postos]

    return render_template(
        "logistica/codigos_postos.html",
        nome_empresa=session.get("nome_empresa", ""),
        distribuidoras=distribuidoras,
        id_fornecedor=id_fornecedor,
        linhas=linhas,
        repetidos=repetidos,
        qtd_com_codigo=sum(1 for l in linhas if l["codigo"]),
        url_voltar=url_for("logistica.configuracoes"),
    )


# ------------------------------------------------------------------
# CARREGAMENTOS
# ------------------------------------------------------------------

def _precos_na_data(cur, cod_empresa, data_ref):
    """Preço de compra de cada produto NO dia do pedido (Informar Preço de
    Compra). Não herda de dia anterior: produto sem preço no dia não pode
    entrar no carregamento (decisão do cliente, 16/12/2026). Preço zero conta
    como não informado (a tela de Operações grava zero quando o campo é apagado)."""
    cur.execute("""
        SELECT cod_produto, preco_compra, data_preco
        FROM precos_compra
        WHERE cod_empresa = %s AND data_preco = %s AND preco_compra > 0
    """, (cod_empresa, data_ref))
    return {
        str(r["cod_produto"]).strip(): {
            "preco": float(r["preco_compra"] or 0),
            "data": r["data_preco"].strftime("%d/%m/%Y"),
        }
        for r in cur.fetchall()
    }


@logistica_bp.route("/carregamentos")
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def carregamentos():
    cod_empresa = _empresa()
    hoje = _hoje_br()
    try:
        ano = int(request.args.get("ano") or hoje.year)
        mes = int(request.args.get("mes") or hoje.month)
    except ValueError:
        ano, mes = hoje.year, hoje.month
    # finalizado = estágio 7. Uma caixa só, "Não finalizados", que abre
    # marcada; desmarcada mostra todos (f=1 diz que o formulário foi enviado).
    ver_andamento = bool(request.args.get("andamento")) if request.args.get("f") else True
    filtro_fin = f"AND c.estagio <> {ESTAGIO_FINALIZADO}" if ver_andamento else ""

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT
                c.id_carregamento, c.numero, c.data_pedido, c.data_carregamento, c.situacao, c.estagio,
                c.estagio_em, c.impresso_em, c.nome_impresso,
                m.nome AS motorista, f.nome_fornecedor AS distribuidora,
                ca.placa AS placa_carreta, cv.placa AS placa_cavalo,
                c.id_transportadora, t.nome_curto AS transportadora, t.nome AS transportadora_nome,
                COALESCE(SUM(i.quantidade), 0) AS volume,
                COALESCE(SUM(i.quantidade * i.preco_unitario), 0) AS valor,
                COUNT(DISTINCT i.cod_filial) AS qtd_postos
            FROM logistica_carregamentos c
            LEFT JOIN logistica_motoristas m ON m.id_motorista = c.id_motorista
            LEFT JOIN fornecedores_combustiveis f ON f.id_fornecedor = c.id_fornecedor
            LEFT JOIN logistica_carretas ca ON ca.id_carreta = c.id_carreta
            LEFT JOIN logistica_cavalos cv ON cv.id_cavalo = c.id_cavalo
            LEFT JOIN logistica_transportadoras t ON t.id_transportadora = c.id_transportadora
            LEFT JOIN logistica_carregamentos_itens i ON i.id_carregamento = c.id_carregamento
            WHERE c.cod_empresa = %s
              AND EXTRACT(YEAR FROM c.data_pedido) = %s
              AND EXTRACT(MONTH FROM c.data_pedido) = %s
              """ + filtro_fin + """
            GROUP BY c.id_carregamento, m.nome, f.nome_fornecedor, ca.placa, cv.placa, t.nome_curto, t.nome
            ORDER BY c.data_pedido DESC, c.numero DESC
        """, (cod_empresa, ano, mes))
        lista = cur.fetchall() or []
        for c in lista:
            c["nome_estagio"] = NOMES_ESTAGIO.get(c["estagio"], "")
        _anexar_estagios(cur, lista)

        # carregamentos ainda abertos em qualquer mês (não se perdem fora do filtro)
        cur.execute("""
            SELECT id_carregamento, numero, data_pedido
            FROM logistica_carregamentos
            WHERE cod_empresa = %s AND situacao = 'ABERTO'
            ORDER BY numero
        """, (cod_empresa,))
        abertos = cur.fetchall() or []

        cur.execute("""
            SELECT id_transportadora, nome_curto, nome
            FROM logistica_transportadoras
            WHERE cod_empresa = %s AND (ativo OR id_transportadora = ANY(%s))
            ORDER BY nome_curto
        """, (cod_empresa, [c["id_transportadora"] for c in lista if c["id_transportadora"]]))
        transportadoras = cur.fetchall() or []
    finally:
        cur.close()
        conn.close()

    return render_template(
        "logistica/carregamentos.html",
        nome_empresa=session.get("nome_empresa", ""),
        carregamentos=lista,
        abertos=abertos,
        transportadoras=transportadoras,
        ano=ano,
        mes=mes,
        anos=sorted(set(range(hoje.year - 2, hoje.year + 2)) | {ano}),
        ver_andamento=ver_andamento,
        estagio_finalizado=ESTAGIO_FINALIZADO,
        total_volume=sum(float(c["volume"]) for c in lista),
        total_valor=sum(float(c["valor"] or 0) for c in lista),
        url_voltar=url_for("logistica.menu_carregamentos"),
    )


@logistica_bp.route("/carregamentos/transportadora", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def carregamentos_transportadora():
    """Grava a janela Selecionar Transportadora. Ela mostra os carregamentos da
    transportadora escolhida (marcados) e os que não têm nenhuma: o marcado
    passa a ser dela, o desmarcado que era dela fica sem. Carregamento de outra
    transportadora nunca é tocado, nem finalizado."""
    cod_empresa = _empresa()
    volta = {k: request.form[k] for k in ("ano", "mes", "f", "andamento") if request.form.get(k)}
    destino = redirect(url_for("logistica.carregamentos", **volta))

    id_transportadora = _inteiro(request.form.get("id_transportadora"))
    marcados = {i for i in map(_inteiro, request.form.getlist("ids")) if i}
    mostrados = {i for i in map(_inteiro, request.form.getlist("mostrados")) if i}
    if not id_transportadora:
        flash("Escolha a transportadora.", "error")
        return destino

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT nome_curto, ativo FROM logistica_transportadoras
            WHERE id_transportadora = %s AND cod_empresa = %s
        """, (id_transportadora, cod_empresa))
        transp = cur.fetchone()
        if not transp:
            flash("Transportadora não encontrada.", "error")
            return destino

        # trava as linhas antes da fotografia: outra gravação não entra no meio
        cur.execute("""
            SELECT id_carregamento FROM logistica_carregamentos
            WHERE cod_empresa = %s AND id_carregamento = ANY(%s)
            ORDER BY id_carregamento FOR UPDATE
        """, (cod_empresa, list(marcados | mostrados)))
        travadas = [r["id_carregamento"] for r in cur.fetchall()]
        # com descarrego em Operações o pedido não muda mais
        com_descarrego = {i for i, d in descarregos_por_id(cur, cod_empresa, travadas).items()
                          if estagio_dos_descarregos(d)}
        cur.execute("""
            SELECT id_carregamento, numero FROM logistica_carregamentos
            WHERE id_carregamento = ANY(%s) AND estagio <> %s
              AND ((id_transportadora IS NULL AND id_carregamento = ANY(%s))
                OR (id_transportadora = %s AND NOT id_carregamento = ANY(%s)))
            ORDER BY numero
        """, (list(com_descarrego), ESTAGIO_FINALIZADO, list(marcados), id_transportadora, list(marcados)))
        recusados = [str(r["numero"]) for r in cur.fetchall()]
        marcados -= com_descarrego
        mostrados -= com_descarrego
        antes = fotografar(cur, travadas)

        postos = 0
        if transp["ativo"]:      # inativa só perde carregamento, não ganha
            cur.execute("""
                UPDATE logistica_carregamentos
                SET id_transportadora = %s, atualizado_em = NOW()
                WHERE cod_empresa = %s AND id_carregamento = ANY(%s)
                  AND id_transportadora IS NULL AND estagio <> %s
            """, (id_transportadora, cod_empresa, list(marcados), ESTAGIO_FINALIZADO))
            postos = cur.rowcount
        cur.execute("""
            UPDATE logistica_carregamentos
            SET id_transportadora = NULL, atualizado_em = NOW()
            WHERE cod_empresa = %s AND id_carregamento = ANY(%s)
              AND id_transportadora = %s AND estagio <> %s
        """, (cod_empresa, list(mostrados - marcados), id_transportadora, ESTAGIO_FINALIZADO))
        tirados = cur.rowcount
        registrar(cur, cod_empresa, antes)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    partes = []
    if postos:
        partes.append(f"{postos} carregamento{'s' if postos > 1 else ''} marcado{'s' if postos > 1 else ''}")
    if tirados:
        partes.append(f"{tirados} desmarcado{'s' if tirados > 1 else ''}")
    flash(f"{transp['nome_curto']}: {' e '.join(partes) if partes else 'nada mudou'}.",
          "success" if partes else "error")
    if recusados:
        flash(f"Não alterado, já tem descarrego em Operações: nº {', '.join(recusados)}.", "error")
    return destino


# ------------------------------------------------------------------
# IMPRIMIR CARREGAMENTOS: várias folhas de uma vez, no modelo da planilha do
# Jefferson. Uma folha por carregamento (motorista + carreta + cavalo).
# ------------------------------------------------------------------

BUCKET_LOGOS_EMPRESAS = "logos-empresas"


def _pode_imprimir():
    return _pode("CARREGAMENTOS") or _pode("ACOMPANHAR_CARREGAMENTOS")


def _barrar_impressao():
    """Sem permissão nova: imprime quem monta ou acompanha."""
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))
    if "cod_empresa" not in session:
        return redirect(url_for("auth.escolher_empresa"))
    if not _pode_imprimir():
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("logistica.menu_logistica"))
    return None


@logistica_bp.route("/carregamentos/imprimir")
def imprimir_carregamentos():
    barrado = _barrar_impressao()
    if barrado:
        return barrado
    hoje = _hoje_br()
    ano = _inteiro(request.args.get("ano")) or hoje.year
    mes = _inteiro(request.args.get("mes")) or hoje.month
    if not (1 <= mes <= 12 and 2000 <= ano <= 2100):
        ano, mes = hoje.year, hoje.month
    ver_andamento = bool(request.args.get("andamento")) if request.args.get("f") else True

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        lista = _lista_acompanhamento(cur, _empresa(), ano, mes, so_andamento=ver_andamento)
    finally:
        cur.close()
        conn.close()
    return render_template(
        "logistica/imprimir_carregamentos.html",
        nome_empresa=session.get("nome_empresa", ""),
        carregamentos=lista,
        ano=ano,
        mes=mes,
        anos=sorted(set(range(hoje.year - 2, hoje.year + 2)) | {ano}),
        ver_andamento=ver_andamento,
        sem_transportadora=[c["numero"] for c in lista if not c["transportadora"]],
        pode_montar=_pode("CARREGAMENTOS"),
        url_voltar=url_for("logistica.menu_carregamentos"),
    )


def _montar_folha(c, itens):
    """Itens agrupados por posto (na ordem da composição): dentro do posto, uma
    linha por combustível, somando os repetidos de mesmo preço. Totais só aqui."""
    postos = {}
    for it in itens:
        qtd, preco = it["quantidade"] or Decimal(0), it["preco_unitario"] or Decimal(0)
        p = postos.setdefault(it["cod_filial"], {
            "nome": it["nome_filial"] or "—", "cnpj": it["cnpj"] or "",
            "linhas": {}, "qtd": Decimal(0), "valor": Decimal(0)})
        linha = p["linhas"].setdefault((it["cod_produto"], preco, it["codigo"]), {
            "produto": it["descricao"] or "—", "codigo": it["codigo"] or "",
            "preco": preco, "qtd": Decimal(0), "valor": Decimal(0)})
        for alvo in (linha, p):
            alvo["qtd"] += qtd
            alvo["valor"] += qtd * preco
    c["postos"] = [{**p, "linhas": list(p["linhas"].values())} for p in postos.values()]
    c["qtd_total"] = sum((p["qtd"] for p in c["postos"]), Decimal(0))
    c["valor_total"] = sum((p["valor"] for p in c["postos"]), Decimal(0))
    return c


def _resumo_por_motorista(folhas, itens, produtos):
    """Litros por viagem (motorista + caminhão + carreta) × combustível, das
    folhas em tela. Gasolinas, depois diesel, depois o resto, como na planilha."""
    nomes = {str(p["cod_produto"]).strip(): p["descricao"] for p in produtos}
    linhas = []
    for c in folhas:
        litros = {}
        for it in itens.get(c["id_carregamento"], []):
            cod = str(it["cod_produto"] or "").strip()
            nomes.setdefault(cod, it["descricao"] or "Sem combustível")
            litros[cod] = litros.get(cod, Decimal(0)) + (it["quantidade"] or Decimal(0))
        linhas.append({"numero": c["numero"], "motorista": c["motorista"], "cavalo": c["cavalo"],
                       "carreta": c["carreta"], "litros": litros, "total": sum(litros.values(), Decimal(0))})

    def ordem(cod):
        nome = nomes[cod].upper()
        if "GASOLINA" in nome:
            return (0, cod)
        return (1, nome) if "DIESEL" in nome else (2, cod)

    colunas = [{"cod": cod, "nome": nomes[cod],
                "total": sum((l["litros"].get(cod, Decimal(0)) for l in linhas), Decimal(0))}
               for cod in sorted(nomes, key=ordem)]
    return {"colunas": colunas, "linhas": linhas,
            "total": sum((l["total"] for l in linhas), Decimal(0))}


@logistica_bp.route("/carregamentos/imprimir/folhas")
def imprimir_carregamentos_folhas():
    """As folhas dos carregamentos marcados, uma embaixo da outra."""
    barrado = _barrar_impressao()
    if barrado:
        return barrado
    cod_empresa = _empresa()
    ids = sorted({i for i in map(_inteiro, request.args.getlist("ids")) if i})
    if not ids:
        flash("Marque pelo menos um carregamento para imprimir.", "error")
        return redirect(url_for("logistica.imprimir_carregamentos"))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("SELECT nome_fantasia, logo, faixa_impressao FROM empresas WHERE cod_empresa = %s",
                    (cod_empresa,))
        empresa = cur.fetchone() or {}
        cur.execute("""
            SELECT c.id_carregamento, c.numero, c.situacao, c.data_pedido, c.data_carregamento,
                   c.base, c.terminal, c.tipo_frete, c.observacao,
                   cv.placa AS cavalo, ca.placa AS carreta, m.nome AS motorista, m.cpf,
                   f.nome_fornecedor AS distribuidora,
                   t.nome AS transportadora, t.cnpj AS transportadora_cnpj, t.logo AS transportadora_logo
            FROM logistica_carregamentos c
            LEFT JOIN logistica_cavalos cv ON cv.id_cavalo = c.id_cavalo
            LEFT JOIN logistica_carretas ca ON ca.id_carreta = c.id_carreta
            LEFT JOIN logistica_motoristas m ON m.id_motorista = c.id_motorista
            LEFT JOIN fornecedores_combustiveis f ON f.id_fornecedor = c.id_fornecedor
            LEFT JOIN logistica_transportadoras t ON t.id_transportadora = c.id_transportadora
            WHERE c.cod_empresa = %s AND c.id_carregamento = ANY(%s)
            ORDER BY c.data_pedido, c.numero
        """, (cod_empresa, ids))
        folhas = cur.fetchall() or []
        cur.execute("""
            SELECT i.id_carregamento, i.cod_filial, i.cod_produto, i.quantidade, i.preco_unitario, i.codigo,
                   fi.nome_filial, fi.cnpj, cb.descricao
            FROM logistica_carregamentos_itens i
            LEFT JOIN filiais fi ON fi.cod_empresa = i.cod_empresa AND fi.cod_filial = i.cod_filial
            LEFT JOIN combustiveis cb ON cb.cod_empresa = i.cod_empresa
                                     AND btrim(cb.cod_produto::text) = btrim(i.cod_produto::text)
            WHERE i.cod_empresa = %s AND i.id_carregamento = ANY(%s)
            ORDER BY i.ordem, i.id_carregamento_item
        """, (cod_empresa, ids))
        itens = {}
        for it in cur.fetchall():
            itens.setdefault(it["id_carregamento"], []).append(it)
        # colunas do resumo: os combustíveis que a empresa já carregou alguma vez
        cur.execute("""
            SELECT cb.cod_produto, cb.descricao FROM combustiveis cb
            WHERE cb.cod_empresa = %s AND EXISTS (
                SELECT 1 FROM logistica_carregamentos_itens i
                WHERE i.cod_empresa = cb.cod_empresa
                  AND btrim(i.cod_produto::text) = btrim(cb.cod_produto::text))
        """, (cod_empresa,))
        produtos = cur.fetchall() or []
    finally:
        cur.close()
        conn.close()

    # Sem transportadora não sai folha (decisão do cliente, 22/12/2026)
    faltam = [c for c in folhas if not c["transportadora"]]
    if faltam:
        flash("Não dá para mostrar: sem transportadora definida no(s) carregamento(s) nº "
              + ", ".join(str(c["numero"]) for c in faltam) + ".", "error")
        dia = faltam[0]["data_pedido"]
        return redirect(url_for("logistica.imprimir_carregamentos", ano=dia.year, mes=dia.month))

    for c in folhas:
        _montar_folha(c, itens.get(c["id_carregamento"], []))
        c["transportadora_logo"] = (storage_url(c["transportadora_logo"], bucket=BUCKET_LOGOS)
                                    if c["transportadora_logo"] else "")
    return render_template(
        "logistica/imprimir_carregamentos_folhas.html",
        nome_empresa=empresa.get("nome_fantasia") or session.get("nome_empresa", ""),
        logo_empresa=storage_url(empresa["logo"], bucket=BUCKET_LOGOS_EMPRESAS) if empresa.get("logo") else "",
        faixa=empresa.get("faixa_impressao") or "",
        folhas=folhas,
        resumo=_resumo_por_motorista(folhas, itens, produtos),
        agora=datetime.now(ZoneInfo("America/Recife")),
    )


@logistica_bp.route("/api/carregamentos/impressos", methods=["POST"])
def marcar_carregamentos_impressos():
    """A folha foi impressa ou copiada: registra quando e por quem, e quem ainda
    estava em Lançado vai a Impresso (os que já passaram não voltam). Aberto
    não conta: ainda está sendo montado."""
    if "id_usuario" not in session or "cod_empresa" not in session or not _pode_imprimir():
        return {"ok": False, "erro": "Sem permissão."}, 403
    dados = request.get_json(silent=True) or {}
    recebidos = dados.get("ids")
    ids = sorted({i for i in (_inteiro(str(x)) for x in recebidos) if i}) if isinstance(recebidos, list) else []
    if not ids:
        return {"ok": False, "erro": "Nenhum carregamento informado."}, 400
    cod_empresa, quem, nome = _empresa(), session.get("id_usuario"), session.get("nome_usuario", "")
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT id_carregamento, estagio FROM logistica_carregamentos
            WHERE cod_empresa = %s AND id_carregamento = ANY(%s) AND situacao = 'FECHADO'
              AND id_transportadora IS NOT NULL
            ORDER BY id_carregamento
            FOR UPDATE
        """, (cod_empresa, ids))
        achados = cur.fetchall() or []
        cur.execute("""
            UPDATE logistica_carregamentos
            SET impresso_em = NOW(), id_usuario_impresso = %s, nome_impresso = %s
            WHERE id_carregamento = ANY(%s)
        """, (quem, nome, [c["id_carregamento"] for c in achados]))
        avancam = [c["id_carregamento"] for c in achados if c["estagio"] == 1]
        if avancam:
            cur.execute("""
                UPDATE logistica_carregamentos
                SET estagio = %s, estagio_em = NOW(), id_usuario_estagio = %s, nome_estagio = %s
                WHERE id_carregamento = ANY(%s)
            """, (ESTAGIO_IMPRESSO, quem, nome, avancam))
            cur.execute("""
                INSERT INTO logistica_carregamentos_estagios
                    (cod_empresa, id_carregamento, estagio_anterior, estagio, id_usuario, nome_usuario)
                SELECT %s, x, 1, %s, %s, %s FROM unnest(%s::int[]) x
            """, (cod_empresa, ESTAGIO_IMPRESSO, quem, nome, avancam))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    return {"ok": True, "marcados": len(achados), "avancaram": len(avancam)}


def _data_iso(texto):
    try:
        return date.fromisoformat((texto or "").strip())
    except (ValueError, AttributeError):
        return None


def _itens_do_carregamento(cur, id_carregamento):
    """Linhas gravadas, na ordem da tela. Carregamento aberto pode ter linha
    incompleta (campos nulos): ela é guardada para não se perder."""
    cur.execute("""
        SELECT cod_filial, cod_produto, quantidade, preco_unitario, preco_manual, codigo
        FROM logistica_carregamentos_itens
        WHERE id_carregamento = %s
        ORDER BY ordem, id_carregamento_item
    """, (id_carregamento,))
    return [
        {
            "cod_filial": r["cod_filial"] or "",
            "cod_produto": str(r["cod_produto"] or "").strip(),
            "quantidade": float(r["quantidade"]) if r["quantidade"] is not None else None,
            "preco_unitario": float(r["preco_unitario"]) if r["preco_unitario"] is not None else None,
            "preco_manual": r["preco_manual"],
            "codigo": r["codigo"] or "",
        }
        for r in cur.fetchall()
    ]


@logistica_bp.route("/carregamentos/novo")
@logistica_bp.route("/carregamentos/<int:id_carregamento>")
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def carregamento_form(id_carregamento=None):
    return _tela_carregamento(id_carregamento)


def _tela_carregamento(id_carregamento, erros=None, somente_leitura=False, voltar=None, modo_qr=None):
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cabecalho, itens = None, []
        if id_carregamento:
            cur.execute("""
                SELECT c.*, t.nome AS transportadora_nome, t.cnpj AS transportadora_cnpj,
                       t.logo AS transportadora_logo
                FROM logistica_carregamentos c
                LEFT JOIN logistica_transportadoras t ON t.id_transportadora = c.id_transportadora
                WHERE c.id_carregamento = %s AND c.cod_empresa = %s
            """, (id_carregamento, cod_empresa))
            cabecalho = cur.fetchone()
            if not cabecalho:
                flash("Carregamento não encontrado.", "error")
                return redirect(url_for("logistica.acompanhar_carregamentos" if somente_leitura
                                        else "logistica.carregamentos"))
            if cabecalho["transportadora_logo"]:
                cabecalho["transportadora_logo"] = storage_url(cabecalho["transportadora_logo"], bucket=BUCKET_LOGOS)
            itens = _itens_do_carregamento(cur, id_carregamento)
            if cabecalho.get("fechado_em"):
                cabecalho["fechado_em_br"] = _utc_para_br(cabecalho["fechado_em"]).strftime("%d/%m/%Y às %H:%M")

        data_pedido = (cabecalho or {}).get("data_pedido") or _hoje_br()

        # Cadastro inativo some das opções, mas continua aparecendo no
        # carregamento antigo que o usou.
        usados = cabecalho or {}
        cur.execute("""
            SELECT id_carreta, placa, ativo, """ + ", ".join(COLUNAS_TANQUES) + """
            FROM logistica_carretas
            WHERE cod_empresa = %s AND (ativo OR id_carreta = %s)
            ORDER BY placa
        """, (cod_empresa, usados.get("id_carreta")))
        lista_carretas = []
        for c in cur.fetchall():
            tanques = [c[t] for t in COLUNAS_TANQUES if c[t]]
            lista_carretas.append({
                "id": c["id_carreta"], "placa": c["placa"],
                "tanques": tanques, "capacidade": sum(tanques),
            })

        cur.execute("""
            SELECT id_cavalo AS id, placa FROM logistica_cavalos
            WHERE cod_empresa = %s AND (ativo OR id_cavalo = %s) ORDER BY placa
        """, (cod_empresa, usados.get("id_cavalo")))
        lista_cavalos = cur.fetchall()

        cur.execute("""
            SELECT id_motorista AS id, nome, cpf FROM logistica_motoristas
            WHERE cod_empresa = %s AND (ativo OR id_motorista = %s) ORDER BY nome
        """, (cod_empresa, usados.get("id_motorista")))
        lista_motoristas = cur.fetchall()

        cur.execute("""
            SELECT id_fornecedor AS id, nome_fornecedor AS nome
            FROM fornecedores_combustiveis
            WHERE cod_empresa = %s AND (COALESCE(ativo, true) OR id_fornecedor = %s)
            ORDER BY nome_fornecedor
        """, (cod_empresa, usados.get("id_fornecedor")))
        lista_distribuidoras = cur.fetchall()

        cur.execute("""
            SELECT cod_filial, nome_filial, cnpj
            FROM filiais
            WHERE cod_empresa = %s AND ativo
            ORDER BY cod_filial
        """, (cod_empresa,))
        postos = [
            {"cod": r["cod_filial"], "nome": r["nome_filial"], "cnpj": r["cnpj"] or ""}
            for r in cur.fetchall()
        ]

        cur.execute("""
            SELECT cod_produto, descricao FROM combustiveis
            WHERE cod_empresa = %s ORDER BY cod_produto
        """, (cod_empresa,))
        produtos = [
            {"cod": str(r["cod_produto"]).strip(), "nome": r["descricao"]}
            for r in cur.fetchall()
        ]

        precos = _precos_na_data(cur, cod_empresa, data_pedido)
        codigos_postos = _codigos_postos(cur, cod_empresa)
        conjuntos = _conjuntos_veiculo_motorista(cur, cod_empresa)
        cur.execute("""
            SELECT DISTINCT base FROM logistica_carregamentos
            WHERE cod_empresa = %s AND base IS NOT NULL ORDER BY base
        """, (cod_empresa,))
        bases = [r["base"] for r in cur.fetchall()]     # sugestões do campo Base
        historico = _historico_estagios(cur, id_carregamento) if id_carregamento else []
        alteracoes_pedido = alteracoes(cur, [id_carregamento])[id_carregamento] if id_carregamento else []
        qrcodes = _qrcodes_por_filial(cur, id_carregamento) if id_carregamento else {}
        comprovantes = _comprovantes_por_filial(cur, id_carregamento) if id_carregamento else {}
        comprovantes_gerais = _comprovantes_gerais(cur, id_carregamento) if id_carregamento else []
        permitidos = None
        if somente_leitura and id_carregamento:
            permitidos = estagios_permitidos(
                descarregos_por_id(cur, cod_empresa, [id_carregamento]).get(id_carregamento))

    finally:
        cur.close()
        conn.close()

    return render_template(
        "logistica/carregamento_form.html",
        nome_empresa=session.get("nome_empresa", ""),
        cab=cabecalho,
        fechado=bool(cabecalho and cabecalho.get("situacao") == "FECHADO"),
        data_pedido=data_pedido.isoformat(),
        itens=itens,
        carretas=lista_carretas,
        cavalos=lista_cavalos,
        motoristas=lista_motoristas,
        distribuidoras=lista_distribuidoras,
        postos=postos,
        produtos=produtos,
        precos=precos,
        codigos_postos=codigos_postos,
        conjuntos=conjuntos,
        erros=erros or [],
        id_carregamento=id_carregamento,
        somente_leitura=somente_leitura,
        estagios=ESTAGIOS_CARREGAMENTO,
        tipos_frete=TIPOS_FRETE,
        bases=bases,
        historico_estagios=historico,
        alteracoes_pedido=alteracoes_pedido,
        estagio_travado=(lambda t: t.strftime("%d/%m/%Y") if t else "")(
            _estagio_travado(cabecalho.get("estagio"), cabecalho.get("estagio_em"))) if cabecalho else "",
        pode_estagio=somente_leitura and _pode("ACOMPANHAR_CARREGAMENTOS"),
        permitidos=permitidos,      # None = livre; com descarrego, só estes estágios
        motivo_nao_reabre=_motivo_nao_reabre(cabecalho, len(qrcodes), len(comprovantes) + len(comprovantes_gerais)) if cabecalho else None,
        # QR Code por posto, no resumo: 'anexar' (Acompanhar) ou 'ver' (Pagar)
        modo_qr=modo_qr if cabecalho else None,
        qrcodes=qrcodes,
        # comprovante por posto: cola-se em Pagar ('anexar'); Acompanhar só vê
        modo_comp=({"ver": "anexar", "anexar": "ver"}.get(modo_qr) if cabecalho else None),
        comprovantes=comprovantes,
        comprovantes_gerais=comprovantes_gerais,
        pago_forcado=bool(cabecalho and cabecalho.get("pago_forcado")),
        url_voltar=url_for(voltar or ("logistica.acompanhar_carregamentos" if somente_leitura
                                      else "logistica.carregamentos")),
    )


# ------------------------------------------------------------------
# SALVAMENTO AUTOMÁTICO (Ajax): grava o próprio carregamento, aberto
# ------------------------------------------------------------------

MAX_LINHAS_CARREGAMENTO = 200
TIPOS_FRETE = ("FOB", "CIF")


def _preco_digitado(it):
    """Valor unitário alterado à mão na linha, ou None para seguir a tabela."""
    if it.get("preco_manual") is not True:
        return None
    preco = _decimal_br(str(it.get("preco_unitario") or ""))
    if preco is None or not preco.is_finite() or not 0 < preco < 10 ** 6:
        return None
    return preco.quantize(Decimal("0.0001")) or None


def _ler_estado(dados):
    """Estado da tela (JSON) → cabeçalho e linhas normalizados. Linha
    incompleta fica com os campos nulos: carregamento aberto aceita."""
    dados = dados or {}
    cab = {c: _inteiro(str(dados.get(c) or ""))
           for c in ("id_carreta", "id_cavalo", "id_motorista", "id_fornecedor")}
    cab["data_pedido"] = _data_iso(dados.get("data_pedido"))
    cab["data_carregamento"] = _data_iso(dados.get("data_carregamento"))
    cab["observacao"] = (str(dados.get("observacao") or "").strip()[:500]) or None
    cab["base"] = (" ".join(str(dados.get("base") or "").split()).upper()[:60]) or None
    cab["terminal"] = (" ".join(str(dados.get("terminal") or "").split()).upper()[:60]) or None
    frete = str(dados.get("tipo_frete") or "").strip().upper()
    cab["tipo_frete"] = frete if frete in TIPOS_FRETE else None
    itens = []
    for it in (dados.get("itens") or [])[:MAX_LINHAS_CARREGAMENTO]:
        it = it or {}
        qtd = _decimal_br(str(it.get("quantidade") or ""))
        if not any(str(it.get(c) or "").strip() for c in ("cod_filial", "cod_produto", "codigo")) and not qtd:
            continue  # linha em branco na tela não é linha do carregamento
        itens.append({
            "preco_manual": _preco_digitado(it),
            "cod_filial": _inteiro(str(it.get("cod_filial") or "")),
            "cod_produto": str(it.get("cod_produto") or "").strip()[:20] or None,
            "quantidade": qtd if qtd else None,
            "codigo": str(it.get("codigo") or "").strip().upper()[:30] or None,
        })
    return cab, itens


def _gravar_carregamento(cur, cod_empresa, id_carregamento, cab, itens):
    """Grava cabeçalho e reescreve a composição. Sem validação de negócio (é o
    salvamento da digitação); só filtra o que não é da empresa, para não
    quebrar em FK. O preço de cada linha é o digitado (preco_manual) ou, sem ele,
    o do dia do pedido (nulo se não houver). Devolve (id_carregamento, numero)."""
    cur.execute("SELECT cod_filial FROM filiais WHERE cod_empresa = %s", (cod_empresa,))
    postos_validos = {r["cod_filial"] for r in cur.fetchall()}
    cur.execute("SELECT cod_produto FROM combustiveis WHERE cod_empresa = %s", (cod_empresa,))
    produtos_validos = {str(r["cod_produto"]).strip() for r in cur.fetchall()}
    for tabela, coluna, campo, extra in (
        ("logistica_carretas", "id_carreta", "id_carreta", ""),
        ("logistica_cavalos", "id_cavalo", "id_cavalo", ""),
        ("logistica_motoristas", "id_motorista", "id_motorista", ""),
        ("fornecedores_combustiveis", "id_fornecedor", "id_fornecedor", ""),
    ):
        if cab[campo]:
            cur.execute(f"SELECT 1 FROM {tabela} WHERE {coluna} = %s AND cod_empresa = %s",
                        (cab[campo], cod_empresa))
            if not cur.fetchone():
                cab[campo] = None

    data_pedido = cab["data_pedido"] or _hoje_br()
    precos = _precos_na_data(cur, cod_empresa, data_pedido)

    if id_carregamento:
        cur.execute("""
            UPDATE logistica_carregamentos
            SET data_pedido = %s, data_carregamento = %s,
                id_carreta = %s, id_cavalo = %s, id_motorista = %s, id_fornecedor = %s,
                observacao = %s, base = %s, terminal = %s, tipo_frete = %s, atualizado_em = NOW()
            WHERE id_carregamento = %s AND cod_empresa = %s
            RETURNING id_carregamento, numero
        """, (data_pedido, cab["data_carregamento"], cab["id_carreta"], cab["id_cavalo"],
              cab["id_motorista"], cab["id_fornecedor"], cab["observacao"],
              cab["base"], cab["terminal"], cab["tipo_frete"],
              id_carregamento, cod_empresa))
    else:
        cur.execute("""
            INSERT INTO logistica_carregamentos (
                cod_empresa, numero, data_pedido, data_carregamento,
                id_carreta, id_cavalo, id_motorista, id_fornecedor,
                observacao, base, terminal, tipo_frete, id_usuario_criacao, situacao
            )
            SELECT %s, COALESCE(MAX(numero), 0) + 1, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ABERTO'
            FROM logistica_carregamentos WHERE cod_empresa = %s
            RETURNING id_carregamento, numero
        """, (cod_empresa, data_pedido, cab["data_carregamento"], cab["id_carreta"],
              cab["id_cavalo"], cab["id_motorista"], cab["id_fornecedor"],
              cab["observacao"], cab["base"], cab["terminal"], cab["tipo_frete"],
              session.get("id_usuario"), cod_empresa))
    r = cur.fetchone()
    id_carregamento, numero = r["id_carregamento"], r["numero"]

    cur.execute("DELETE FROM logistica_carregamentos_itens WHERE id_carregamento = %s",
                (id_carregamento,))
    for n, it in enumerate(itens, start=1):
        cod_filial = it["cod_filial"] if it["cod_filial"] in postos_validos else None
        produto = it["cod_produto"] if it["cod_produto"] in produtos_validos else None
        manual = it["preco_manual"] if produto else None
        preco = manual or (precos.get(produto, {}).get("preco") if produto else None)
        cur.execute("""
            INSERT INTO logistica_carregamentos_itens (
                cod_empresa, id_carregamento, cod_filial, cod_produto,
                quantidade, preco_unitario, preco_manual, codigo, ordem
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (cod_empresa, id_carregamento, cod_filial, produto,
              it["quantidade"], preco, manual is not None, it["codigo"], n * 10))
    return id_carregamento, numero


@logistica_bp.route("/api/carregamentos/salvar", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def api_salvar_carregamento():
    """Salvamento automático da tela: grava o carregamento (cria no primeiro
    envio). Só carregamento ABERTO: fechado é recusado (409)."""
    cod_empresa = _empresa()
    corpo = request.get_json(silent=True) or {}
    id_carregamento = _inteiro(str(corpo.get("id_carregamento") or ""))
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        if id_carregamento:
            cur.execute("""
                SELECT situacao FROM logistica_carregamentos
                WHERE id_carregamento = %s AND cod_empresa = %s
                FOR UPDATE
            """, (id_carregamento, cod_empresa))
            r = cur.fetchone()
            if not r:
                return {"ok": False, "erro": "Carregamento não encontrado."}, 404
            if r["situacao"] == "FECHADO":
                return {"ok": False, "erro": "Carregamento fechado: reabra para alterar."}, 409
        cab, itens = _ler_estado(corpo.get("dados"))
        antes = fotografar(cur, [id_carregamento]) if id_carregamento else {}
        id_carregamento, numero = _gravar_carregamento(cur, cod_empresa, id_carregamento, cab, itens)
        registrar(cur, cod_empresa, antes)
        cur.execute("SELECT atualizado_em FROM logistica_carregamentos WHERE id_carregamento = %s",
                    (id_carregamento,))
        momento = cur.fetchone()["atualizado_em"]
        conn.commit()
        return {"ok": True, "id_carregamento": id_carregamento, "numero": numero,
                "hora": _utc_para_br(momento).strftime("%H:%M:%S")}
    except Exception as e:
        conn.rollback()
        return {"ok": False, "erro": str(e)}, 500
    finally:
        cur.close()
        conn.close()


# ------------------------------------------------------------------
# FECHAR / REABRIR
# ------------------------------------------------------------------

def _validar_fechamento(cur, cod_empresa, cab, itens):
    """Tudo o que um carregamento precisa para ser fechado. A mesma regra está
    em validarCarga(), no template — mexer numa é mexer na outra.
    Devolve [{"linha", "campo", "msg"}]; linha = posição na tela (1, 2...)."""
    erros = []

    def erro(msg, linha=None, campo=None):
        erros.append({"linha": linha, "campo": campo, "msg": msg})

    if not cab.get("data_pedido"):
        erro("Informe a data do pedido.", campo="data_pedido")
    if not cab.get("data_carregamento"):
        erro("Informe a data do carregamento.", campo="data_carregamento")
    for campo, rotulo in (("id_carreta", "a carreta"), ("id_cavalo", "o cavalo"),
                          ("id_motorista", "o motorista"), ("id_fornecedor", "a distribuidora")):
        if not cab.get(campo):
            erro(f"Escolha {rotulo}.", campo=campo)

    cur.execute("SELECT cod_filial FROM filiais WHERE cod_empresa = %s", (cod_empresa,))
    postos_validos = {r["cod_filial"] for r in cur.fetchall()}
    cur.execute("SELECT cod_produto, descricao FROM combustiveis WHERE cod_empresa = %s", (cod_empresa,))
    nomes_produtos = {str(r["cod_produto"]).strip(): r["descricao"] for r in cur.fetchall()}
    codigos_dist = _codigos_postos(cur, cod_empresa).get(str(cab.get("id_fornecedor")), {})
    data_pedido = cab.get("data_pedido")
    precos_dia = _precos_na_data(cur, cod_empresa, data_pedido) if data_pedido else {}

    if not itens:
        erro("A composição não tem nenhuma linha.")
    for n, it in enumerate(itens, start=1):
        cod_filial = it["cod_filial"] or None
        produto = it["cod_produto"] or ""
        if not cab.get("id_fornecedor"):
            erro(f"Linha {n}: escolha a distribuidora antes do posto.", n, "posto")
        elif cod_filial not in postos_validos:
            erro(f"Linha {n}: escolha o posto.", n, "posto")
        if produto not in nomes_produtos:
            erro(f"Linha {n}: escolha o produto.", n, "produto")
        if not it["quantidade"] or it["quantidade"] <= 0:
            erro(f"Linha {n}: informe a quantidade.", n, "quantidade")
        if produto in nomes_produtos and data_pedido and produto not in precos_dia \
                and not it["preco_manual"]:
            erro(f"Linha {n}: não há preço de compra de {nomes_produtos[produto]} "
                 f"em {data_pedido.strftime('%d/%m/%Y')} — digite o valor unitário ou informe em "
                 "Carregamentos → Informar Preço de Compra.", n, "preco")
        if cab.get("id_fornecedor") and cod_filial in postos_validos:
            cadastrado = codigos_dist.get(str(cod_filial))
            if not cadastrado:
                erro(f"Linha {n}: o posto não tem código cadastrado nesta distribuidora "
                     "(Configurações de Logística → Códigos dos Postos).", n, "codigo")
            elif (it["codigo"] or "").strip().upper() != cadastrado:
                erro(f"Linha {n}: o código deste posto na distribuidora é {cadastrado}.", n, "codigo")
    return erros


@logistica_bp.route("/carregamentos/<int:id_carregamento>/fechar", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def fechar_carregamento(id_carregamento):
    """Confere o que está GRAVADO (a tela descarrega o salvamento automático
    antes de pedir). Com erro, volta à tela com tudo marcado; sem erro, grava o
    preço do dia em cada linha sem valor digitado à mão e fecha."""
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT * FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s
            FOR UPDATE
        """, (id_carregamento, cod_empresa))
        cab = cur.fetchone()
        if not cab:
            flash("Carregamento não encontrado.", "error")
            return redirect(url_for("logistica.carregamentos"))
        if cab["situacao"] == "FECHADO":
            flash(f"O carregamento nº {cab['numero']} já está fechado.", "success")
            return redirect(url_for("logistica.carregamento_form", id_carregamento=id_carregamento))

        cur.execute("""
            SELECT id_carregamento_item, cod_filial, cod_produto, quantidade, codigo, preco_manual
            FROM logistica_carregamentos_itens
            WHERE id_carregamento = %s ORDER BY ordem, id_carregamento_item
        """, (id_carregamento,))
        linhas = cur.fetchall()
        itens = [{"cod_filial": r["cod_filial"], "cod_produto": str(r["cod_produto"] or "").strip(),
                  "quantidade": r["quantidade"], "codigo": r["codigo"],
                  "preco_manual": r["preco_manual"]} for r in linhas]

        erros = _validar_fechamento(cur, cod_empresa, cab, itens)
        if erros:
            conn.rollback()
        else:
            antes = fotografar(cur, [id_carregamento])
            precos = _precos_na_data(cur, cod_empresa, cab["data_pedido"])
            for r, it in zip(linhas, itens):
                if it["preco_manual"]:
                    continue        # valor alterado à mão: fica como foi digitado
                cur.execute("""UPDATE logistica_carregamentos_itens
                               SET preco_unitario = %s, atualizado_em = NOW()
                               WHERE id_carregamento_item = %s""",
                            (precos[it["cod_produto"]]["preco"], r["id_carregamento_item"]))
            cur.execute("""
                UPDATE logistica_carregamentos
                SET situacao = 'FECHADO', fechado_em = NOW(),
                    id_usuario_fechamento = %s, nome_fechamento = %s, atualizado_em = NOW()
                WHERE id_carregamento = %s
            """, (session.get("id_usuario"), session.get("nome_usuario"), id_carregamento))
            registrar(cur, cod_empresa, antes)
            conn.commit()
    finally:
        cur.close()
        conn.close()

    if erros:
        return _tela_carregamento(id_carregamento, erros=erros)
    flash(f"Carregamento nº {cab['numero']} fechado.", "success")
    return redirect(url_for("logistica.carregamento_form", id_carregamento=id_carregamento))


@logistica_bp.route("/carregamentos/<int:id_carregamento>/reabrir", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def reabrir_carregamento(id_carregamento):
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT * FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s
            FOR UPDATE
        """, (id_carregamento, _empresa()))
        cab = cur.fetchone()
        qtd_qr = qtd_comp = 0
        if cab:
            cur.execute("SELECT COUNT(*) AS n FROM logistica_carregamentos_qrcodes WHERE id_carregamento = %s",
                        (id_carregamento,))
            qtd_qr = cur.fetchone()["n"]
            cur.execute("SELECT COUNT(*) AS n FROM logistica_carregamentos_comprovantes WHERE id_carregamento = %s",
                        (id_carregamento,))
            qtd_comp = cur.fetchone()["n"]
        motivo = _motivo_nao_reabre(cab, qtd_qr, qtd_comp) if cab else None
        r = None
        if cab and cab["situacao"] == "FECHADO" and not motivo:
            antes = fotografar(cur, [id_carregamento])
            cur.execute("""
                UPDATE logistica_carregamentos
                SET situacao = 'ABERTO', fechado_em = NULL, id_usuario_fechamento = NULL,
                    nome_fechamento = NULL, impresso_em = NULL, id_usuario_impresso = NULL,
                    nome_impresso = NULL, atualizado_em = NOW()
                WHERE id_carregamento = %s
                RETURNING numero
            """, (id_carregamento,))
            r = cur.fetchone()
            registrar(cur, _empresa(), antes)
        conn.commit()
    finally:
        cur.close()
        conn.close()
    if motivo:
        flash(f"O carregamento nº {cab['numero']} não pode ser reaberto: {motivo}.", "error")
    elif r:
        flash(f"Carregamento nº {r['numero']} reaberto: as alterações voltam a ser salvas sozinhas.", "success")
    return redirect(url_for("logistica.carregamento_form", id_carregamento=id_carregamento))


def _motivo_nao_reabre(cab, qtd_qr=0, qtd_comp=0):
    """Carregamento que já andou depois de fechado não volta à montagem:
    estágio além de Lançado, QR Code anexado ou pagamento (comprovante ou
    marcado como pago). Devolve o motivo, ou None se pode reabrir."""
    motivos = []
    if (cab.get("estagio") or 1) != 1:
        motivos.append(f"já está no estágio {pos_estagio(cab['estagio'])} · {NOMES_ESTAGIO.get(cab['estagio'], '')}")
    if qtd_qr or cab.get("qr_texto") or cab.get("qr_imagem"):
        motivos.append("tem QR Code anexado")
    if cab.get("comprovante_imagem") or qtd_comp:
        motivos.append("tem comprovante de pagamento")
    elif cab.get("pago_forcado"):
        motivos.append("está marcado como pago")
    return ", ".join(motivos) or None


# ------------------------------------------------------------------
# CONJUNTO CARRETA × CAVALO × MOTORISTA — aprendido dos carregamentos
# ------------------------------------------------------------------

def _conjuntos_veiculo_motorista(cur, cod_empresa):
    """Para cada carreta, cavalo e motorista, os outros dois do carregamento
    FECHADO mais recente (data do pedido, depois número) em que ele apareceu.
    É o "aprendizado": sem carregamento não há sugestão; o conjunto que se
    desfaz é trocado pelo novo no próximo carregamento fechado. Aberto (em
    digitação) não ensina. Nada gravado.
    {"carreta": {"4": {"id_cavalo": 3, "id_motorista": 4, "numero": 9}}, ...}"""
    resultado = {}
    for chave, coluna in (("carreta", "id_carreta"), ("cavalo", "id_cavalo"),
                          ("motorista", "id_motorista")):
        cur.execute(f"""
            SELECT DISTINCT ON ({coluna})
                   {coluna} AS chave, id_carreta, id_cavalo, id_motorista, numero
            FROM logistica_carregamentos
            WHERE cod_empresa = %s AND {coluna} IS NOT NULL AND situacao = 'FECHADO'
            ORDER BY {coluna}, data_pedido DESC, numero DESC
        """, (cod_empresa,))
        resultado[chave] = {
            str(r["chave"]): {"id_carreta": r["id_carreta"], "id_cavalo": r["id_cavalo"],
                              "id_motorista": r["id_motorista"], "numero": r["numero"]}
            for r in cur.fetchall()
        }
    return resultado


@logistica_bp.route("/carregamentos/<int:id_carregamento>/excluir", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def excluir_carregamento(id_carregamento):
    """Só exclui carregamento sem nenhuma linha na composição (e, portanto,
    aberto: fechado sempre tem linha). Para excluir, remove-se antes cada linha."""
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""SELECT COUNT(*) FROM logistica_carregamentos_itens
                       WHERE id_carregamento = %s""", (id_carregamento,))
        if cur.fetchone()[0]:
            flash("Este carregamento tem linhas na composição. Remova todas as linhas antes de excluir.", "error")
            return redirect(url_for("logistica.carregamento_form", id_carregamento=id_carregamento))
        cur.execute("""
            DELETE FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s AND situacao = 'ABERTO'
        """, (id_carregamento, _empresa()))
        conn.commit()
        flash("Carregamento excluído." if cur.rowcount else "Carregamento não encontrado.",
              "success" if cur.rowcount else "error")
    finally:
        cur.close()
        conn.close()
    return redirect(url_for("logistica.carregamentos"))


# ------------------------------------------------------------------
# ACOMPANHAR CARREGAMENTOS — consulta + estágio
# ------------------------------------------------------------------

# O estágio é por onde a carga anda depois de montada; não é a situação
# (ABERTO/FECHADO), que é da montagem. Só carregamento fechado muda de estágio.
ESTAGIOS_CARREGAMENTO = [
    (1, "Lançado"), (8, "Impresso"), (2, "Pago"), (3, "Liberado"), (4, "Carregando"),
    (5, "Em trânsito"), (6, "Entregue"), (7, "Finalizado"),
]
# O código é só identidade (Impresso entrou depois, com o 8): a ORDEM é a da
# lista acima. Nunca comparar códigos com < ou > — usar pos_estagio.
NOMES_ESTAGIO = dict(ESTAGIOS_CARREGAMENTO)
ESTAGIO_IMPRESSO = 8
_POSICAO_ESTAGIO = {cod: i for i, (cod, _) in enumerate(ESTAGIOS_CARREGAMENTO, 1)}


@logistica_bp.app_template_global("pos_estagio")
def pos_estagio(codigo):
    """O número do estágio na tela (a posição dele na sequência)."""
    return _POSICAO_ESTAGIO.get(codigo, 0)


def _historico_estagios(cur, id_carregamento):
    cur.execute("""
        SELECT estagio_anterior, estagio, nome_usuario, criado_em
        FROM logistica_carregamentos_estagios
        WHERE id_carregamento = %s
        ORDER BY criado_em DESC, id_carregamento_estagio DESC
    """, (id_carregamento,))
    return [
        {"de": NOMES_ESTAGIO.get(r["estagio_anterior"], "—"),
         "para": NOMES_ESTAGIO.get(r["estagio"], "?"), "estagio": r["estagio"],
         "nome": r["nome_usuario"] or "",
         "quando": _utc_para_br(r["criado_em"]).strftime("%d/%m/%Y %H:%M")}
        for r in cur.fetchall()
    ]


def _momento_curto(momento):
    """'18/12 às 17h27' (hora local)."""
    return momento.strftime("%d/%m às %Hh%M")


def _historicos_estagio_lista(cur, ids):
    """Para cada carregamento, os estágios por onde passou, do mais antigo ao
    mais recente: o 1 · Lançado é o fechamento (quem fechou e quando); depois,
    cada mudança gravada em logistica_carregamentos_estagios."""
    if not ids:
        return {}
    ids = list(ids)
    saida = {i: [] for i in ids}
    cur.execute("""
        SELECT id_carregamento, fechado_em, nome_fechamento
        FROM logistica_carregamentos WHERE id_carregamento = ANY(%s)
    """, (ids,))
    for r in cur.fetchall():
        if r["fechado_em"]:
            saida[r["id_carregamento"]].append({
                "estagio": 1, "nome_estagio": NOMES_ESTAGIO[1], "nome": r["nome_fechamento"] or "",
                "momento": _utc_para_br(r["fechado_em"]), "fechamento": True,
            })
    cur.execute("""
        SELECT id_carregamento, estagio, nome_usuario, criado_em
        FROM logistica_carregamentos_estagios
        WHERE id_carregamento = ANY(%s)
        ORDER BY criado_em, id_carregamento_estagio
    """, (ids,))
    for r in cur.fetchall():
        saida[r["id_carregamento"]].append({
            "estagio": r["estagio"], "nome_estagio": NOMES_ESTAGIO.get(r["estagio"], "?"),
            "nome": r["nome_usuario"] or "", "momento": _utc_para_br(r["criado_em"]), "fechamento": False,
        })
    for lista in saida.values():
        lista.sort(key=lambda h: h["momento"])
        for h in lista:
            h["quando"] = h["momento"].strftime("%d/%m/%Y %H:%M")
            h["curto"] = _momento_curto(h["momento"])
    return saida


def _estagio_travado(estagio, estagio_em):
    """Finalizado só aceita mudança no mesmo dia (hora local) em que foi
    finalizado. Devolve a data da finalização quando travado, senão None."""
    if estagio != ESTAGIO_FINALIZADO or not estagio_em:
        return None
    dia = _utc_para_br(estagio_em).date()
    return dia if dia < _hoje_br() else None


def _anexar_estagios(cur, lista):
    """Põe em cada carregamento da lista o histórico e a trava do estágio."""
    hist = _historicos_estagio_lista(cur, [c["id_carregamento"] for c in lista])
    for c in lista:
        c["hist_estagio"] = hist.get(c["id_carregamento"], [])
        c["ult_estagio"] = c["hist_estagio"][-1] if c["hist_estagio"] else None
        travado = _estagio_travado(c["estagio"], c.get("estagio_em"))
        c["estagio_travado"] = travado.strftime("%d/%m/%Y") if travado else ""
        c["impresso_br"] = _momento_curto(_utc_para_br(c["impresso_em"])) if c.get("impresso_em") else ""


# SQL do "pago" (derivado, não é coluna): o número de comprovantes (por posto
# + os colados "de uma vez", sem posto) alcança o número de postos — 3 postos e
# 3 comprovantes = pago —, ou marcado "pago sem comprovante" (pago_forcado). O
# comprovante_imagem do carregamento inteiro é o modelo antigo, sem tela.
SQL_POSTOS_CARREG = """(SELECT COUNT(DISTINCT i0.cod_filial) FROM logistica_carregamentos_itens i0
    WHERE i0.id_carregamento = c.id_carregamento)"""
SQL_PAGO = f"""(c.comprovante_imagem IS NOT NULL OR c.pago_forcado OR (
    {SQL_POSTOS_CARREG} > 0 AND
    (SELECT COUNT(*) FROM logistica_carregamentos_comprovantes p WHERE p.id_carregamento = c.id_carregamento)
      >= {SQL_POSTOS_CARREG}))"""


def _lista_acompanhamento(cur, cod_empresa, ano, mes, estagio=None, pagos=None, so_andamento=False,
                         datas_lancamento=None):
    """Carregamentos do mês (ou do ano, com mes=None) para Acompanhar e Pagar.
    pagos: None = todos, True = só pagos, False = só em aberto.
    so_andamento: só os não finalizados (estágio < 7).
    datas_lancamento: só os lançados (fechados) nesses dias, hora local; com
    ela o mês/ano não vale — ontem pode ser do mês anterior."""
    filtros, params = [], [cod_empresa]
    if datas_lancamento:
        filtros.append("AND (c.fechado_em AT TIME ZONE 'UTC' AT TIME ZONE 'America/Recife')::date = ANY(%s)")
        params.append(list(datas_lancamento))
        mes = None
    else:
        filtros.append("AND EXTRACT(YEAR FROM c.data_pedido) = %s")
        params.append(ano)
    if so_andamento:
        filtros.append(f"AND c.estagio <> {ESTAGIO_FINALIZADO}")
    if mes:
        filtros.append("AND EXTRACT(MONTH FROM c.data_pedido) = %s")
        params.append(mes)
    if estagio:
        filtros.append("AND c.estagio = %s")
        params.append(estagio)
    if pagos is True:
        filtros.append(f"AND {SQL_PAGO}")
    elif pagos is False:
        filtros.append(f"AND NOT {SQL_PAGO}")
    cur.execute(f"""
        SELECT
            c.id_carregamento, c.numero, c.data_pedido, c.data_carregamento, c.situacao,
            c.estagio, c.estagio_em, c.nome_estagio, c.impresso_em, c.nome_impresso,
            (SELECT COUNT(*) FROM logistica_carregamentos_qrcodes q
              WHERE q.id_carregamento = c.id_carregamento AND q.imagem IS NOT NULL) AS qtd_qr_img,
            (SELECT COUNT(*) FROM logistica_carregamentos_qrcodes q
              WHERE q.id_carregamento = c.id_carregamento AND q.texto IS NOT NULL) AS qtd_qr_txt,
            c.comprovante_imagem, c.pago_forcado, c.pago_em, c.nome_pago,
            (SELECT COUNT(*) FROM logistica_carregamentos_comprovantes p
              WHERE p.id_carregamento = c.id_carregamento) AS qtd_comp,
            {SQL_PAGO} AS pago,
            m.nome AS motorista, f.nome_fornecedor AS distribuidora,
            ca.placa AS placa_carreta, cv.placa AS placa_cavalo,
            t.nome_curto AS transportadora, t.nome AS transportadora_nome,
            COALESCE(SUM(i.quantidade), 0) AS volume,
            COALESCE(SUM(i.quantidade * i.preco_unitario), 0) AS valor,
            COUNT(DISTINCT i.cod_filial) AS qtd_postos
        FROM logistica_carregamentos c
        LEFT JOIN logistica_motoristas m ON m.id_motorista = c.id_motorista
        LEFT JOIN fornecedores_combustiveis f ON f.id_fornecedor = c.id_fornecedor
        LEFT JOIN logistica_carretas ca ON ca.id_carreta = c.id_carreta
        LEFT JOIN logistica_cavalos cv ON cv.id_cavalo = c.id_cavalo
        LEFT JOIN logistica_transportadoras t ON t.id_transportadora = c.id_transportadora
        LEFT JOIN logistica_carregamentos_itens i ON i.id_carregamento = c.id_carregamento
        WHERE c.cod_empresa = %s
          {" ".join(filtros)}
        GROUP BY c.id_carregamento, m.nome, f.nome_fornecedor, ca.placa, cv.placa, t.nome_curto, t.nome
        ORDER BY c.data_pedido DESC, c.numero DESC
    """, params)
    lista = cur.fetchall() or []
    for c in lista:
        c["estagio_em_br"] = (_utc_para_br(c["estagio_em"]).strftime("%d/%m/%Y %H:%M")
                              if c["estagio_em"] else "")
        c["pag"] = _pagamento_json(c)
    _anexar_estagios(cur, lista)
    return lista


def _em_andamento(cur, cod_empresa):
    """Carregamentos fechados ainda não finalizados, de qualquer mês, por estágio."""
    cur.execute("""
        SELECT estagio, COUNT(*) AS qtd
        FROM logistica_carregamentos
        WHERE cod_empresa = %s AND situacao = 'FECHADO' AND estagio <> 7
        GROUP BY estagio
    """, (cod_empresa,))
    return {r["estagio"]: r["qtd"] for r in cur.fetchall()}



@logistica_bp.route("/carregamentos/acompanhar")
@permissao_obrigatoria("LOGISTICA", "ACOMPANHAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def acompanhar_carregamentos():
    cod_empresa = _empresa()
    hoje = _hoje_br()
    try:
        ano = int(request.args.get("ano") or hoje.year)
        mes = int(request.args.get("mes") or hoje.month)
    except ValueError:
        ano, mes = hoje.year, hoje.month
    estagio = _inteiro(request.args.get("estagio") or "")
    if estagio not in NOMES_ESTAGIO:
        estagio = None
    # "Não finalizados", como em Montar: abre marcada; desmarcada mostra todos
    # (f=1 diz que o formulário foi enviado). Estágio escolhido no filtro vale
    # sozinho — senão "7 · Finalizado" com a caixa marcada nunca mostraria nada.
    ver_andamento = bool(request.args.get("andamento")) if request.args.get("f") else True

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        lista = _lista_acompanhamento(cur, cod_empresa, ano, mes, estagio=estagio,
                                      so_andamento=ver_andamento and not estagio)
        dias = sorted({c["data_pedido"] for c in lista})
        descarregos = descarregos_dos_carregamentos(cur, cod_empresa, dias)
        # O descarrego já muda o estágio na hora em que é lançado; aqui só se
        # acerta o que escapou (carregamento fechado depois do descarrego etc.)
        if any(fora_do_estagio(c, descarregos.get(c["id_carregamento"])) for c in lista):
            sincronizar_estagios(cur, cod_empresa, dias)
            conn.commit()
            lista = _lista_acompanhamento(cur, cod_empresa, ano, mes, estagio=estagio,
                                          so_andamento=ver_andamento and not estagio)
        for c in lista:
            c["desc"] = descarregos.get(c["id_carregamento"])
            c["permitidos"] = estagios_permitidos(c["desc"])
        em_andamento = _em_andamento(cur, cod_empresa)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "logistica/acompanhar_carregamentos.html",
        nome_empresa=session.get("nome_empresa", ""),
        carregamentos=lista,
        em_andamento=em_andamento,
        estagios=ESTAGIOS_CARREGAMENTO,
        estagio=estagio,
        ver_andamento=ver_andamento,
        ano=ano,
        mes=mes,
        anos=sorted(set(range(hoje.year - 2, hoje.year + 2)) | {ano}),
        total_volume=sum(float(c["volume"]) for c in lista),
        total_valor=sum(float(c["valor"] or 0) for c in lista),
        modo="acompanhar",
        url_voltar=url_for("logistica.menu_carregamentos"),
    )


@logistica_bp.route("/carregamentos/acompanhar/<int:id_carregamento>")
@permissao_obrigatoria("LOGISTICA", "ACOMPANHAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def acompanhar_carregamento(id_carregamento):
    """A mesma tela de Montar, só leitura, com o estágio."""
    return _tela_carregamento(id_carregamento, somente_leitura=True, modo_qr="anexar")


@logistica_bp.route("/carregamentos/pagar/<int:id_carregamento>")
@permissao_obrigatoria("LOGISTICA", "PAGAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def ver_carregamento_pagar(id_carregamento):
    """A mesma tela só leitura, aberta de Pagar (o financeiro pode não ter Acompanhar)."""
    return _tela_carregamento(id_carregamento, somente_leitura=True, voltar="logistica.pagar_carregamentos",
                              modo_qr="ver")


@logistica_bp.route("/api/carregamentos/<int:id_carregamento>/estagio", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "ACOMPANHAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def mudar_estagio_carregamento(id_carregamento):
    """Muda o estágio (para a frente ou para trás, para corrigir) e grava o
    histórico. Só carregamento fechado: aberto ainda está sendo montado."""
    dados = request.get_json(silent=True) or {}
    novo = _inteiro(str(dados.get("estagio") or ""))
    if novo not in NOMES_ESTAGIO:
        return {"ok": False, "erro": "Estágio inválido."}, 400

    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT numero, situacao, estagio, estagio_em FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s
            FOR UPDATE
        """, (id_carregamento, cod_empresa))
        cab = cur.fetchone()
        if not cab:
            conn.rollback()
            return {"ok": False, "erro": "Carregamento não encontrado."}, 404
        travado = _estagio_travado(cab["estagio"], cab["estagio_em"])
        if travado:
            conn.rollback()
            return {"ok": False, "erro": f"O carregamento nº {cab['numero']} foi finalizado em "
                                         f"{travado.strftime('%d/%m/%Y')}: o estágio só se altera no "
                                         "mesmo dia da finalização."}, 409
        if cab["situacao"] != "FECHADO":
            conn.rollback()
            return {"ok": False, "erro": f"O carregamento nº {cab['numero']} ainda está aberto: "
                                         "só muda de estágio depois de fechado."}, 409
        if cab["estagio"] == novo:
            conn.rollback()
            return {"ok": True, "estagio": novo, "sem_mudanca": True}
        permitidos = estagios_permitidos(
            descarregos_por_id(cur, cod_empresa, [id_carregamento]).get(id_carregamento))
        if permitidos is not None and novo not in permitidos:
            conn.rollback()
            pode_ir = ESTAGIO_FINALIZADO in permitidos
            return {"ok": False, "erro": f"O carregamento nº {cab['numero']} já tem descarrego em Operações e está "
                                         "travado: " + ("só pode passar a Finalizado." if pode_ir else
                                                        "passa a Entregue sozinho quando todos os postos descarregarem.")}, 409

        nome = session.get("nome_usuario", "")
        cur.execute("""
            UPDATE logistica_carregamentos
            SET estagio = %s, estagio_em = NOW(), id_usuario_estagio = %s,
                nome_estagio = %s, atualizado_em = NOW()
            WHERE id_carregamento = %s
            RETURNING estagio_em
        """, (novo, session.get("id_usuario"), nome, id_carregamento))
        quando = cur.fetchone()["estagio_em"]
        cur.execute("""
            INSERT INTO logistica_carregamentos_estagios
                (cod_empresa, id_carregamento, estagio_anterior, estagio, id_usuario, nome_usuario)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (cod_empresa, id_carregamento, cab["estagio"], novo, session.get("id_usuario"), nome))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    return {
        "ok": True, "estagio": novo, "pos": pos_estagio(novo), "nome_estagio": NOMES_ESTAGIO[novo],
        "anterior": NOMES_ESTAGIO.get(cab["estagio"], ""),
        "quando": _utc_para_br(quando).strftime("%d/%m/%Y %H:%M"), "nome": nome,
        "curto": _momento_curto(_utc_para_br(quando)),
    }


# ------------------------------------------------------------------
# QR CODE DO PEDIDO (17/12/2026)
#
# Quem acompanha cola, da área de transferência, a imagem do QR Code e/ou o
# texto dele. Ter qualquer um dos dois marca o pedido como feito (derivado,
# não é coluna). Cada colagem troca só a parte colada; a outra fica.
# ------------------------------------------------------------------

BUCKET_QRCODES = "logistica-qrcodes"
TIPOS_IMAGEM_QR = {"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp", "image/gif": ".gif"}
MAX_BYTES_IMAGEM_QR = 5 * 1024 * 1024
MAX_CHARS_TEXTO_QR = 5000


def _qrcodes_por_filial(cur, id_carregamento):
    """{cod_filial (texto): {texto, imagem (url), quando, nome}} do carregamento."""
    cur.execute("""
        SELECT cod_filial, texto, imagem, atualizado_em, nome_usuario
        FROM logistica_carregamentos_qrcodes
        WHERE id_carregamento = %s
    """, (id_carregamento,))
    return {str(r["cod_filial"]): _qrcode_filial_json(r) for r in cur.fetchall()}


def _qrcode_filial_json(r):
    return {
        "texto": r.get("texto") or "",
        "imagem": storage_url(r["imagem"], bucket=BUCKET_QRCODES) if r.get("imagem") else "",
        "quando": _utc_para_br(r["atualizado_em"]).strftime("%d/%m/%Y %H:%M") if r.get("atualizado_em") else "",
        "nome": r.get("nome_usuario") or "",
    }


@logistica_bp.route("/api/carregamentos/<int:id_carregamento>/qrcode/<int:cod_filial>", methods=["POST", "DELETE"])
@permissao_obrigatoria("LOGISTICA", "ACOMPANHAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def qrcode_carregamento_filial(id_carregamento, cod_filial):
    """POST: grava a imagem (arquivo `imagem`) e/ou o texto (`texto`) colados
    para um posto do carregamento. DELETE: tira o QR Code desse posto; com
    ?parte=imagem ou ?parte=texto, só aquela parte (as duas colunas da tela)."""
    cod_empresa = _empresa()
    remover = request.method == "DELETE"
    parte = (request.args.get("parte") or "").strip().lower()
    if remover and parte not in ("", "imagem", "texto"):
        return {"ok": False, "erro": "Parte inválida."}, 400
    texto = None
    dados = None
    extensao = None
    if not remover:
        if "texto" in request.form:
            texto = request.form.get("texto", "").strip()
            if not texto:
                return {"ok": False, "erro": "O texto colado está vazio."}, 400
            if len(texto) > MAX_CHARS_TEXTO_QR:
                return {"ok": False, "erro": "Texto grande demais para um QR Code."}, 400
        arquivo = request.files.get("imagem")
        if arquivo is not None:
            extensao = TIPOS_IMAGEM_QR.get((arquivo.mimetype or "").lower())
            if not extensao:
                return {"ok": False, "erro": "O que foi colado não é uma imagem (PNG, JPG, WEBP ou GIF)."}, 400
            dados = arquivo.read()
            if not dados:
                return {"ok": False, "erro": "A imagem colada está vazia."}, 400
            if len(dados) > MAX_BYTES_IMAGEM_QR:
                return {"ok": False, "erro": "Imagem grande demais (máximo 5 MB)."}, 400
            # sempre reduzida: a colagem chega no tamanho da tela de quem copiou
            dados, extensao = reduzir_imagem_colada(dados, extensao, "qrcode")
        if texto is None and dados is None:
            return {"ok": False, "erro": "Cole a imagem ou o texto do QR Code."}, 400

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    caminho_novo = None
    apagar_depois = None
    linha = None
    try:
        cur.execute("""
            SELECT numero, situacao FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s
            FOR UPDATE
        """, (id_carregamento, cod_empresa))
        cab = cur.fetchone()
        if not cab:
            conn.rollback()
            return {"ok": False, "erro": "Carregamento não encontrado."}, 404
        cur.execute("""
            SELECT imagem, texto FROM logistica_carregamentos_qrcodes
            WHERE id_carregamento = %s AND cod_filial = %s
        """, (id_carregamento, cod_filial))
        atual = cur.fetchone()

        # tirar uma parte só: a outra fica; sem nenhuma das duas, a linha sai
        fica_outra = atual and ((parte == "imagem" and atual["texto"]) or
                                (parte == "texto" and atual["imagem"]))
        if remover and fica_outra:
            cur.execute(f"""
                UPDATE logistica_carregamentos_qrcodes
                SET {"imagem" if parte == "imagem" else "texto"} = NULL,
                    id_usuario = %s, nome_usuario = %s, atualizado_em = NOW()
                WHERE id_carregamento = %s AND cod_filial = %s
                RETURNING texto, imagem, atualizado_em, nome_usuario
            """, (session.get("id_usuario"), session.get("nome_usuario", ""), id_carregamento, cod_filial))
            linha = cur.fetchone()
            if parte == "imagem":
                apagar_depois = atual["imagem"]
        elif remover:
            if atual:
                cur.execute("""
                    DELETE FROM logistica_carregamentos_qrcodes
                    WHERE id_carregamento = %s AND cod_filial = %s
                """, (id_carregamento, cod_filial))
                apagar_depois = atual["imagem"]
        else:
            if cab["situacao"] != "FECHADO":
                conn.rollback()
                return {"ok": False, "erro": f"O carregamento nº {cab['numero']} ainda está aberto: "
                                             "feche-o em Montar Carregamentos antes de anexar o QR Code."}, 409
            cur.execute("""
                SELECT 1 FROM logistica_carregamentos_itens
                WHERE id_carregamento = %s AND cod_filial = %s LIMIT 1
            """, (id_carregamento, cod_filial))
            if not cur.fetchone():
                conn.rollback()
                return {"ok": False, "erro": "Esse posto não está no carregamento."}, 400
            if dados is not None:
                caminho_novo = storage_upload(io.BytesIO(dados), f"qrcode{extensao}", cod_empresa,
                                              bucket=BUCKET_QRCODES)
                apagar_depois = atual["imagem"] if atual else None
            cur.execute("""
                INSERT INTO logistica_carregamentos_qrcodes
                    (cod_empresa, id_carregamento, cod_filial, texto, imagem, id_usuario, nome_usuario)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id_carregamento, cod_filial) DO UPDATE SET
                    texto = COALESCE(EXCLUDED.texto, logistica_carregamentos_qrcodes.texto),
                    imagem = COALESCE(EXCLUDED.imagem, logistica_carregamentos_qrcodes.imagem),
                    id_usuario = EXCLUDED.id_usuario, nome_usuario = EXCLUDED.nome_usuario,
                    atualizado_em = NOW()
                RETURNING texto, imagem, atualizado_em, nome_usuario
            """, (cod_empresa, id_carregamento, cod_filial, texto, caminho_novo,
                  session.get("id_usuario"), session.get("nome_usuario", "")))
            linha = cur.fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        if caminho_novo:
            storage_deletar(caminho_novo, bucket=BUCKET_QRCODES)
        raise
    finally:
        cur.close()
        conn.close()

    # o arquivo antigo só sai depois do commit
    if apagar_depois:
        try:
            storage_deletar(apagar_depois, bucket=BUCKET_QRCODES)
        except Exception:
            pass
    return {"ok": True, "qr": _qrcode_filial_json(linha) if linha else None}


# ------------------------------------------------------------------
# PAGAR CARREGAMENTOS (17/12/2026)
#
# O financeiro abre o QR Code do pedido (imagem ou texto), paga no sistema
# do banco e cola aqui a imagem do comprovante. Comprovante = pago; sem ele,
# "Forçar pagamento" marca pago do mesmo jeito. Só carregamento fechado se
# paga, e pagar um carregamento ainda Lançado o leva ao estágio 2 (Pago).
# ------------------------------------------------------------------

BUCKET_COMPROVANTES = "logistica-comprovantes"
ESTAGIO_PAGO = 2


def _pagamento_json(c):
    """Situação de pagamento de um carregamento (ou None, em aberto)."""
    if not (c.get("comprovante_imagem") or c.get("pago_forcado")):
        return None
    return {
        "imagem": (storage_url(c["comprovante_imagem"], bucket=BUCKET_COMPROVANTES)
                   if c.get("comprovante_imagem") else ""),
        "forcado": bool(c.get("pago_forcado")) and not c.get("comprovante_imagem"),
        "quando": _utc_para_br(c["pago_em"]).strftime("%d/%m/%Y %H:%M") if c.get("pago_em") else "",
        "nome": c.get("nome_pago") or "",
    }


def _comprovantes_por_filial(cur, id_carregamento):
    """{cod_filial (texto): {imagem (url), quando, nome}} do carregamento."""
    cur.execute("""
        SELECT cod_filial, imagem, atualizado_em, nome_usuario
        FROM logistica_carregamentos_comprovantes
        WHERE id_carregamento = %s AND cod_filial IS NOT NULL
    """, (id_carregamento,))
    return {str(r["cod_filial"]): _comprovante_json(r) for r in cur.fetchall()}


def _comprovantes_gerais(cur, id_carregamento):
    """Os colados "de uma vez", sem posto, na ordem em que foram colados."""
    cur.execute("""
        SELECT id_carregamento_comprovante, imagem, atualizado_em, nome_usuario
        FROM logistica_carregamentos_comprovantes
        WHERE id_carregamento = %s AND cod_filial IS NULL
        ORDER BY criado_em, id_carregamento_comprovante
    """, (id_carregamento,))
    return [dict(_comprovante_json(r), id=r["id_carregamento_comprovante"]) for r in cur.fetchall()]


MAX_BYTES_PDF_COMPROVANTE = 20 * 1024 * 1024


def _ler_comprovante(arquivo):
    """Lê o comprovante enviado (imagem ou PDF) e devolve (dados, extensao) já
    reduzido; ValueError traz a mensagem para a tela. O PDF é reconhecido pelo
    conteúdo: nem todo navegador manda o tipo certo."""
    dados = arquivo.read(MAX_BYTES_PDF_COMPROVANTE + 1)
    if not dados:
        raise ValueError("O arquivo do comprovante está vazio.")
    if b"%PDF" in dados[:1024]:
        if len(dados) > MAX_BYTES_PDF_COMPROVANTE:
            raise ValueError("PDF grande demais (máximo 20 MB).")
        arquivo.stream.seek(0)
        with preparar_pdf_reduzido(arquivo, "comprovante.pdf") as (caminho, _, _, _):
            with open(caminho, "rb") as fh:
                return fh.read(), ".pdf"
    extensao = TIPOS_IMAGEM_QR.get((arquivo.mimetype or "").lower())
    if not extensao:
        raise ValueError("O comprovante precisa ser imagem (PNG, JPG, WEBP ou GIF) ou PDF.")
    if len(dados) > MAX_BYTES_IMAGEM_QR:
        raise ValueError("Imagem grande demais (máximo 5 MB).")
    return reduzir_imagem_colada(dados, extensao, "comprovante")


def _comprovante_json(r):
    return {
        "pdf": r["imagem"].lower().endswith(".pdf"),
        "imagem": storage_url(r["imagem"], bucket=BUCKET_COMPROVANTES),
        "quando": _utc_para_br(r["atualizado_em"]).strftime("%d/%m/%Y %H:%M") if r.get("atualizado_em") else "",
        "nome": r.get("nome_usuario") or "",
    }


@logistica_bp.route("/api/carregamentos/<int:id_carregamento>/comprovante/<int:cod_filial>",
                    methods=["POST", "DELETE"])
@logistica_bp.route("/api/carregamentos/<int:id_carregamento>/comprovante-geral",
                    methods=["POST"], defaults={"cod_filial": None, "id_comprovante": None})
@logistica_bp.route("/api/carregamentos/<int:id_carregamento>/comprovante-geral/<int:id_comprovante>",
                    methods=["DELETE"], defaults={"cod_filial": None})
@permissao_obrigatoria("LOGISTICA", "PAGAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def comprovante_carregamento_filial(id_carregamento, cod_filial, id_comprovante=None):
    """Comprovante de um posto (cod_filial) ou "de uma vez" (geral, sem posto:
    cada POST acrescenta um; DELETE tira o id_comprovante)."""
    geral = cod_filial is None
    """POST com `imagem` (comprovante: imagem ou PDF) para um posto do carregamento;
    DELETE tira o comprovante desse posto. Quando todo posto tem comprovante,
    o carregamento está pago, e um carregamento ainda Lançado vai a 2 · Pago."""
    cod_empresa = _empresa()
    remover = request.method == "DELETE"
    dados = extensao = None
    if not remover:
        arquivo = request.files.get("imagem")
        if arquivo is None:
            return {"ok": False, "erro": "Anexe a imagem ou o PDF do comprovante."}, 400
        try:
            dados, extensao = _ler_comprovante(arquivo)
        except ValueError as e:
            return {"ok": False, "erro": str(e)}, 400

    nome = session.get("nome_usuario", "")
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    caminho_novo = apagar_depois = linha = None
    estagio_novo = None
    try:
        cur.execute("""
            SELECT numero, situacao, estagio FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s
            FOR UPDATE
        """, (id_carregamento, cod_empresa))
        cab = cur.fetchone()
        if not cab:
            conn.rollback()
            return {"ok": False, "erro": "Carregamento não encontrado."}, 404
        if geral:
            cur.execute("""
                SELECT imagem FROM logistica_carregamentos_comprovantes
                WHERE id_carregamento = %s AND cod_filial IS NULL AND id_carregamento_comprovante = %s
            """, (id_carregamento, id_comprovante or 0))
        else:
            cur.execute("""
                SELECT imagem FROM logistica_carregamentos_comprovantes
                WHERE id_carregamento = %s AND cod_filial = %s
            """, (id_carregamento, cod_filial))
        atual = cur.fetchone()
        if remover:
            if atual and geral:
                cur.execute("""
                    DELETE FROM logistica_carregamentos_comprovantes
                    WHERE id_carregamento_comprovante = %s
                """, (id_comprovante,))
                apagar_depois = atual["imagem"]
            elif atual:
                cur.execute("""
                    DELETE FROM logistica_carregamentos_comprovantes
                    WHERE id_carregamento = %s AND cod_filial = %s
                """, (id_carregamento, cod_filial))
                apagar_depois = atual["imagem"]
        elif geral:
            if cab["situacao"] != "FECHADO":
                conn.rollback()
                return {"ok": False, "erro": f"O carregamento nº {cab['numero']} ainda está aberto: "
                                             "só se paga depois de fechado."}, 409
            caminho_novo = storage_upload(io.BytesIO(dados), f"comprovante{extensao}", cod_empresa,
                                          bucket=BUCKET_COMPROVANTES)
            cur.execute("""
                INSERT INTO logistica_carregamentos_comprovantes
                    (cod_empresa, id_carregamento, cod_filial, imagem, id_usuario, nome_usuario)
                VALUES (%s, %s, NULL, %s, %s, %s)
            """, (cod_empresa, id_carregamento, caminho_novo, session.get("id_usuario"), nome))
        else:
            if cab["situacao"] != "FECHADO":
                conn.rollback()
                return {"ok": False, "erro": f"O carregamento nº {cab['numero']} ainda está aberto: "
                                             "só se paga depois de fechado."}, 409
            cur.execute("""
                SELECT 1 FROM logistica_carregamentos_itens
                WHERE id_carregamento = %s AND cod_filial = %s LIMIT 1
            """, (id_carregamento, cod_filial))
            if not cur.fetchone():
                conn.rollback()
                return {"ok": False, "erro": "Esse posto não está no carregamento."}, 400
            caminho_novo = storage_upload(io.BytesIO(dados), f"comprovante{extensao}", cod_empresa,
                                          bucket=BUCKET_COMPROVANTES)
            apagar_depois = atual["imagem"] if atual else None
            cur.execute("""
                INSERT INTO logistica_carregamentos_comprovantes
                    (cod_empresa, id_carregamento, cod_filial, imagem, id_usuario, nome_usuario)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (id_carregamento, cod_filial) DO UPDATE SET
                    imagem = EXCLUDED.imagem, id_usuario = EXCLUDED.id_usuario,
                    nome_usuario = EXCLUDED.nome_usuario, atualizado_em = NOW()
                RETURNING imagem, atualizado_em, nome_usuario
            """, (cod_empresa, id_carregamento, cod_filial, caminho_novo, session.get("id_usuario"), nome))
            linha = cur.fetchone()

        cur.execute(f"SELECT {SQL_PAGO} AS pago FROM logistica_carregamentos c WHERE c.id_carregamento = %s",
                    (id_carregamento,))
        pago = cur.fetchone()["pago"]
        # todos os postos pagos: Lançado vai a 2 · Pago (desfazer não volta o estágio)
        if not remover and pago and pos_estagio(cab["estagio"]) < pos_estagio(ESTAGIO_PAGO):
            estagio_novo = ESTAGIO_PAGO
            cur.execute("""
                UPDATE logistica_carregamentos
                SET estagio = %s, estagio_em = NOW(), id_usuario_estagio = %s, nome_estagio = %s
                WHERE id_carregamento = %s
            """, (ESTAGIO_PAGO, session.get("id_usuario"), nome, id_carregamento))
            cur.execute("""
                INSERT INTO logistica_carregamentos_estagios
                    (cod_empresa, id_carregamento, estagio_anterior, estagio, id_usuario, nome_usuario)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (cod_empresa, id_carregamento, cab["estagio"], ESTAGIO_PAGO, session.get("id_usuario"), nome))
        conn.commit()
    except Exception:
        conn.rollback()
        if caminho_novo:
            storage_deletar(caminho_novo, bucket=BUCKET_COMPROVANTES)
        raise
    finally:
        cur.close()
        conn.close()

    if apagar_depois:
        try:
            storage_deletar(apagar_depois, bucket=BUCKET_COMPROVANTES)
        except Exception:
            pass
    gerais = None
    if geral:
        conn = get_connection()
        cur = conn.cursor(cursor_factory=RealDictCursor)
        try:
            gerais = _comprovantes_gerais(cur, id_carregamento)
        finally:
            cur.close()
            conn.close()
    return {"ok": True, "comp": _comprovante_json(linha) if linha else None, "gerais": gerais,
            "pago": bool(pago), "estagio": estagio_novo, "nome_estagio": NOMES_ESTAGIO.get(estagio_novo, "")}


# Pagar: o filtro de data do lançamento vai só até anteontem
DIAS_FILTRO_LANCAMENTO = 3


@logistica_bp.route("/carregamentos/pagar")
@permissao_obrigatoria("LOGISTICA", "PAGAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def pagar_carregamentos():
    cod_empresa = _empresa()
    hoje = _hoje_br()
    ano = _inteiro(request.args.get("ano") or "") or hoje.year
    mes = _inteiro(request.args.get("mes") or "")      # vazio = o ano todo
    if mes is not None and not 1 <= mes <= 12:
        mes = None
    # checkboxes: sem o formulário enviado (primeira abertura), só os em aberto
    if request.args.get("f"):
        ver_abertos = bool(request.args.get("abertos"))
        ver_pagos = bool(request.args.get("pagos"))
    else:
        ver_abertos, ver_pagos = True, False
    pagos = None if ver_abertos == ver_pagos else ver_pagos

    # data do lançamento (o fechamento): só hoje, ontem e anteontem, em caixinhas.
    # "Todas" (abre assim, nenhuma data marcada) = sem filtro; data marcada =
    # só as datas marcadas, inclusive as três juntas.
    datas_opcoes = [hoje - timedelta(days=n) for n in range(DIAS_FILTRO_LANCAMENTO)]
    escolhidas = {d for d in (_data_iso(x) for x in request.args.getlist("dl")) if d in datas_opcoes}
    filtro_datas = sorted(escolhidas) or None

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        lista = _lista_acompanhamento(cur, cod_empresa, ano, mes, pagos=pagos,
                                      datas_lancamento=filtro_datas)
        if not ver_abertos and not ver_pagos:
            lista = []
    finally:
        cur.close()
        conn.close()

    return render_template(
        "logistica/acompanhar_carregamentos.html",
        nome_empresa=session.get("nome_empresa", ""),
        carregamentos=lista,
        estagios=ESTAGIOS_CARREGAMENTO,
        nomes_estagio=NOMES_ESTAGIO,
        ano=ano,
        mes=mes,
        ver_abertos=ver_abertos,
        ver_pagos=ver_pagos,
        datas_lancamento=[
            {"iso": d.isoformat(), "rotulo": d.strftime("%d/%m"),
             "nome": ("Hoje", "Ontem", "Anteontem")[i], "marcada": bool(filtro_datas) and d in filtro_datas}
            for i, d in enumerate(datas_opcoes)
        ],
        filtro_datas=[d.isoformat() for d in filtro_datas] if filtro_datas else [],
        anos=sorted(set(range(hoje.year - 2, hoje.year + 2)) | {ano}),
        total_volume=sum(float(c["volume"]) for c in lista),
        total_valor=sum(float(c["valor"] or 0) for c in lista),
        modo="pagar",
        url_voltar=url_for("logistica.menu_carregamentos"),
    )


@logistica_bp.route("/api/carregamentos/<int:id_carregamento>/pagamento", methods=["POST", "DELETE"])
@permissao_obrigatoria("LOGISTICA", "PAGAR_CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def pagamento_carregamento(id_carregamento):
    """POST com `imagem` (comprovante colado) ou `forcar=1` (pago sem comprovante).
    DELETE: volta a em aberto (o estágio não volta sozinho)."""
    cod_empresa = _empresa()
    remover = request.method == "DELETE"
    forcar = request.form.get("forcar") == "1"
    arquivo = None if remover else request.files.get("imagem")
    if not remover:
        if arquivo is not None:
            extensao = TIPOS_IMAGEM_QR.get((arquivo.mimetype or "").lower())
            if not extensao:
                return {"ok": False, "erro": "O que foi colado não é uma imagem (PNG, JPG, WEBP ou GIF)."}, 400
            dados = arquivo.read()
            if not dados:
                return {"ok": False, "erro": "A imagem colada está vazia."}, 400
            if len(dados) > MAX_BYTES_IMAGEM_QR:
                return {"ok": False, "erro": "Imagem grande demais (máximo 5 MB)."}, 400
            dados, extensao = reduzir_imagem_colada(dados, extensao, "comprovante")
        elif not forcar:
            return {"ok": False, "erro": "Cole a imagem do comprovante ou force o pagamento."}, 400

    nome = session.get("nome_usuario", "")
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    caminho_novo = None
    apagar_depois = None
    estagio_novo = None
    try:
        cur.execute("""
            SELECT numero, situacao, estagio, comprovante_imagem FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s
            FOR UPDATE
        """, (id_carregamento, cod_empresa))
        cab = cur.fetchone()
        if not cab:
            conn.rollback()
            return {"ok": False, "erro": "Carregamento não encontrado."}, 404

        if remover:
            cur.execute("""
                UPDATE logistica_carregamentos
                SET comprovante_imagem = NULL, pago_forcado = false, pago_em = NULL,
                    id_usuario_pago = NULL, nome_pago = NULL, atualizado_em = NOW()
                WHERE id_carregamento = %s
            """, (id_carregamento,))
            apagar_depois = cab["comprovante_imagem"]
            linha = None
        else:
            if cab["situacao"] != "FECHADO":
                conn.rollback()
                return {"ok": False, "erro": f"O carregamento nº {cab['numero']} ainda está aberto: "
                                             "feche-o em Montar Carregamentos antes de pagar."}, 409
            if arquivo is not None:
                caminho_novo = storage_upload(io.BytesIO(dados), f"comprovante{extensao}", cod_empresa,
                                              bucket=BUCKET_COMPROVANTES)
                apagar_depois = cab["comprovante_imagem"]
                cur.execute("""
                    UPDATE logistica_carregamentos
                    SET comprovante_imagem = %s, pago_forcado = false, pago_em = NOW(),
                        id_usuario_pago = %s, nome_pago = %s, atualizado_em = NOW()
                    WHERE id_carregamento = %s
                    RETURNING comprovante_imagem, pago_forcado, pago_em, nome_pago
                """, (caminho_novo, session.get("id_usuario"), nome, id_carregamento))
            else:
                # forçar não apaga um comprovante que já exista
                cur.execute("""
                    UPDATE logistica_carregamentos
                    SET pago_forcado = true, pago_em = COALESCE(pago_em, NOW()),
                        id_usuario_pago = COALESCE(id_usuario_pago, %s),
                        nome_pago = COALESCE(nome_pago, %s), atualizado_em = NOW()
                    WHERE id_carregamento = %s
                    RETURNING comprovante_imagem, pago_forcado, pago_em, nome_pago
                """, (session.get("id_usuario"), nome, id_carregamento))
            linha = cur.fetchone()

            if pos_estagio(cab["estagio"]) < pos_estagio(ESTAGIO_PAGO):
                estagio_novo = ESTAGIO_PAGO
                cur.execute("""
                    UPDATE logistica_carregamentos
                    SET estagio = %s, estagio_em = NOW(), id_usuario_estagio = %s, nome_estagio = %s
                    WHERE id_carregamento = %s
                """, (ESTAGIO_PAGO, session.get("id_usuario"), nome, id_carregamento))
                cur.execute("""
                    INSERT INTO logistica_carregamentos_estagios
                        (cod_empresa, id_carregamento, estagio_anterior, estagio, id_usuario, nome_usuario)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (cod_empresa, id_carregamento, cab["estagio"], ESTAGIO_PAGO,
                      session.get("id_usuario"), nome))
        conn.commit()
    except Exception:
        conn.rollback()
        if caminho_novo:
            storage_deletar(caminho_novo, bucket=BUCKET_COMPROVANTES)
        raise
    finally:
        cur.close()
        conn.close()

    if apagar_depois:
        try:
            storage_deletar(apagar_depois, bucket=BUCKET_COMPROVANTES)
        except Exception:
            pass
    return {
        "ok": True,
        "pag": _pagamento_json(linha) if linha else None,
        "estagio": estagio_novo,
        "nome_estagio": NOMES_ESTAGIO.get(estagio_novo, ""),
        **({"nome": session.get("nome_usuario", ""),
            "quando": _hoje_hora_br().strftime("%d/%m/%Y %H:%M"),
            "curto": _momento_curto(_hoje_hora_br())} if estagio_novo else {}),
    }


def _hoje_hora_br():
    return datetime.now(ZoneInfo("America/Recife")).replace(tzinfo=None)


@logistica_bp.route("/api/precos-compra")
@permissao_obrigatoria("LOGISTICA", "CARREGAMENTOS", redirecionar_para="logistica.menu_logistica")
def api_precos_compra():
    """Preços sugeridos quando a data do pedido muda na tela."""
    data_ref = (request.args.get("data") or "").strip()
    if not data_ref:
        return {"ok": False, "erro": "Informe a data."}, 400
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        return {"ok": True, "precos": _precos_na_data(cur, _empresa(), data_ref)}
    finally:
        cur.close()
        conn.close()


# ------------------------------------------------------------------
# DESPESAS (01/12/2026)
#
# Despesa do caminhão lançada dia a dia: motorista, cavalo, carreta, conta
# (fixa de 1 a 15 por empresa), descritivo, valor e anexos (foto ou PDF,
# reduzidos no envio). Total e resumos são calculados na consulta.
# ------------------------------------------------------------------

QTD_CONTAS_DESPESA = 15
BUCKET_DESPESAS = "logistica-despesas"
EXTENSOES_IMAGEM_DESPESA = {".jpg", ".jpeg", ".png", ".webp", ".heic", ".heif"}
EXTENSOES_PDF_DESPESA = {".pdf"}

# Ponto de partida de cada empresa (lista do Jefferson, 01/12/2026). A tela
# cria as 15 na primeira abertura; depois disso o nome é editável e o número
# é a identidade. De 9 a 15 nascem inativas, como reserva.
CONTAS_DESPESAS_PADRAO = {
    1: "Salário",
    2: "Diária",
    3: "Combustível",
    4: "Manutenção - Mão de Obra",
    5: "Manutenção - Peças",
    6: "Pneus",
    7: "Pedágios",
    8: "Gerais",
}
# Quem pagou: mesma lista valida o POST e monta o seletor.
PAGA_POR_DESPESA = [("MOTORISTA", "Motorista"), ("EMPRESA", "Empresa")]
ROTULO_PAGA_POR = dict(PAGA_POR_DESPESA)

# Contas que nascem sem obrigar anexo (conta e descritivos); as demais obrigam.
CONTAS_SEM_ANEXO_PADRAO = {2}  # Diária

DESCRITIVO_GERAL = "Geral"  # em toda conta (01/12/2026)
DESCRITIVOS_PADRAO = {
    1: ["Salário"],
    2: ["Diária"],
    3: ["Diesel S10", "Diesel Comum", "Arla"],
    4: ["Manutenção Mão de Obra"],
    5: ["Peças Carreta", "Lubrificação"],
    6: ["Borracharia"],
    7: ["Pedágio"],
    8: ["Extintor de Incêndio", "Itens para o Motorista"],
}


def _tipo_arquivo_despesa(nome):
    extensao = os.path.splitext(nome or "")[1].lower()
    if extensao in EXTENSOES_IMAGEM_DESPESA:
        return "imagem"
    if extensao in EXTENSOES_PDF_DESPESA:
        return "pdf"
    return None


def _garantir_contas_despesa(cur, cod_empresa):
    """Cria as 15 contas (e os descritivos de partida) na primeira vez.
    Idempotente: conta que já existe não é tocada."""
    cur.execute(
        "SELECT numero FROM logistica_contas_despesas WHERE cod_empresa = %s",
        (cod_empresa,),
    )
    existentes = {r["numero"] for r in cur.fetchall()}
    if len(existentes) >= QTD_CONTAS_DESPESA:
        return False
    for numero in range(1, QTD_CONTAS_DESPESA + 1):
        if numero in existentes:
            continue
        nome = CONTAS_DESPESAS_PADRAO.get(numero, f"Conta {numero:02d}")
        cur.execute(
            """
            INSERT INTO logistica_contas_despesas (cod_empresa, numero, nome, ativo, exige_anexo)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            RETURNING id_conta_despesa
            """,
            (cod_empresa, numero, nome, numero in CONTAS_DESPESAS_PADRAO,
             numero not in CONTAS_SEM_ANEXO_PADRAO),
        )
        linha = cur.fetchone()
        if linha:
            # "Geral" em toda conta, última opção da lista: nenhuma fica sem opção.
            cur.execute(
                """
                INSERT INTO logistica_despesas_descritivos
                    (cod_empresa, id_conta_despesa, nome, ordem, exige_anexo)
                VALUES (%s, %s, %s, 1000, %s)
                ON CONFLICT DO NOTHING
                """,
                (cod_empresa, linha["id_conta_despesa"], DESCRITIVO_GERAL,
                 numero not in CONTAS_SEM_ANEXO_PADRAO),
            )
            for ordem, descritivo in enumerate(DESCRITIVOS_PADRAO.get(numero, []), start=1):
                cur.execute(
                    """
                    INSERT INTO logistica_despesas_descritivos
                        (cod_empresa, id_conta_despesa, nome, ordem, exige_anexo)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                    """,
                    (cod_empresa, linha["id_conta_despesa"], descritivo, ordem * 10,
                     numero not in CONTAS_SEM_ANEXO_PADRAO),
                )
    return True


def _contas_e_descritivos(cur, cod_empresa):
    cur.execute(
        """
        SELECT id_conta_despesa AS id, numero, nome, ativo, exige_anexo
        FROM logistica_contas_despesas
        WHERE cod_empresa = %s
        ORDER BY numero
        """,
        (cod_empresa,),
    )
    contas = cur.fetchall() or []
    cur.execute(
        """
        SELECT id_descritivo AS id, id_conta_despesa, nome, ativo, ordem, exige_anexo
        FROM logistica_despesas_descritivos
        WHERE cod_empresa = %s
        ORDER BY ordem, nome
        """,
        (cod_empresa,),
    )
    por_conta = {}
    for d in cur.fetchall() or []:
        por_conta.setdefault(d["id_conta_despesa"], []).append(d)
    for c in contas:
        c["descritivos"] = por_conta.get(c["id"], [])
    return contas


def _veiculos_e_motoristas(cur, cod_empresa):
    cur.execute("""
        SELECT id_motorista AS id, nome, ativo FROM logistica_motoristas
        WHERE cod_empresa = %s ORDER BY ativo DESC, nome
    """, (cod_empresa,))
    motoristas = cur.fetchall() or []
    cur.execute("""
        SELECT id_cavalo AS id, placa, ativo FROM logistica_cavalos
        WHERE cod_empresa = %s ORDER BY ativo DESC, placa
    """, (cod_empresa,))
    cavalos = cur.fetchall() or []
    cur.execute("""
        SELECT id_carreta AS id, placa, ativo FROM logistica_carretas
        WHERE cod_empresa = %s ORDER BY ativo DESC, placa
    """, (cod_empresa,))
    carretas = cur.fetchall() or []
    return motoristas, cavalos, carretas


SQL_DESPESAS = """
    SELECT d.id_despesa, d.data_despesa, d.valor, d.observacao,
           d.id_motorista, d.id_cavalo, d.id_carreta, d.id_conta_despesa, d.id_descritivo,
           m.nome AS motorista, cv.placa AS cavalo, cr.placa AS carreta,
           c.numero AS conta_numero, c.nome AS conta_nome, ds.nome AS descritivo,
           u.nome AS usuario,
           d.cod_filial, d.fornecedor_externo, d.transportadora_propria, f.nome_filial, d.paga_por,
           d.aprovada, d.aprovada_em, d.nome_aprovou
    FROM logistica_despesas d
    JOIN logistica_contas_despesas c ON c.id_conta_despesa = d.id_conta_despesa
    LEFT JOIN logistica_despesas_descritivos ds ON ds.id_descritivo = d.id_descritivo
    LEFT JOIN logistica_motoristas m ON m.id_motorista = d.id_motorista
    LEFT JOIN logistica_cavalos cv ON cv.id_cavalo = d.id_cavalo
    LEFT JOIN logistica_carretas cr ON cr.id_carreta = d.id_carreta
    LEFT JOIN usuarios u ON u.id_usuario = d.id_usuario
    LEFT JOIN filiais f ON f.cod_empresa = d.cod_empresa AND f.cod_filial = d.cod_filial
"""


def _filiais_empresa(cur, cod_empresa):
    """Postos da empresa para o seletor "onde foi feita a despesa". Logística
    serve a rede inteira, então não recorta por usuarios_filiais."""
    cur.execute(
        """
        SELECT cod_filial, nome_filial, ativo FROM filiais
        WHERE cod_empresa = %s
        ORDER BY cod_filial
        """,
        (cod_empresa,),
    )
    return cur.fetchall() or []


def _anexar_arquivos(cur, despesas):
    """Põe em cada despesa a lista dos seus anexos, com a URL pública."""
    ids = [d["id_despesa"] for d in despesas]
    por_despesa = {}
    if ids:
        cur.execute(
            """
            SELECT id_arquivo, id_despesa, tipo, arquivo, nome_original,
                   tamanho_bytes, tamanho_original_bytes
            FROM logistica_despesas_arquivos
            WHERE id_despesa = ANY(%s)
            ORDER BY id_arquivo
            """,
            (ids,),
        )
        for a in cur.fetchall() or []:
            a["url"] = storage_url(a["arquivo"], bucket=BUCKET_DESPESAS)
            por_despesa.setdefault(a["id_despesa"], []).append(a)
    for d in despesas:
        d["arquivos"] = por_despesa.get(d["id_despesa"], [])
    return despesas


def _pode_despesas_algum():
    return any(_pode(o) for o in ("MENU_DESPESAS", "LANCAR_DESPESAS", "CONSULTAR_DESPESAS", "CONTAS_DESPESAS",
                                  "APROVADORES_DESPESAS"))


@logistica_bp.route("/despesas")
def menu_despesas():
    """Abre com o menu ou com qualquer uma das opções de dentro."""
    if "id_usuario" not in session:
        return redirect(url_for("auth.index"))
    if "cod_empresa" not in session:
        return redirect(url_for("auth.escolher_empresa"))
    if not _pode_despesas_algum():
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("logistica.menu_logistica"))
    return render_template(
        "logistica/menu_despesas.html",
        nome_empresa=session.get("nome_empresa", ""),
        pode={o: _pode(o) for o in ("LANCAR_DESPESAS", "CONSULTAR_DESPESAS", "CONTAS_DESPESAS",
                                     "APROVADORES_DESPESAS")},
        url_voltar=url_for("logistica.menu_logistica"),
    )


# ----------------------------- contas -----------------------------

@logistica_bp.route("/despesas/contas", methods=["GET", "POST"])
@permissao_obrigatoria("LOGISTICA", "CONTAS_DESPESAS", redirecionar_para="logistica.menu_despesas")
def contas_despesas():
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        if _garantir_contas_despesa(cur, cod_empresa):
            conn.commit()

        if request.method == "POST":
            acao = request.form.get("acao")
            exige_anexo = request.form.get("exige_anexo") == "on"
            if acao == "conta":
                id_conta = _inteiro(request.form.get("id_conta_despesa"))
                nome = " ".join((request.form.get("nome") or "").split())
                ativo = request.form.get("ativo") == "on"
                if not nome:
                    flash("Informe o nome da conta.", "error")
                else:
                    cur.execute(
                        """
                        UPDATE logistica_contas_despesas
                        SET nome = %s, ativo = %s, exige_anexo = %s, atualizado_em = NOW()
                        WHERE id_conta_despesa = %s AND cod_empresa = %s
                        """,
                        (nome[:80], ativo, exige_anexo, id_conta, cod_empresa),
                    )
                    conn.commit()
                    flash("Conta salva." if cur.rowcount else "Conta não encontrada.",
                          "success" if cur.rowcount else "error")

            elif acao == "descritivo":
                id_conta = _inteiro(request.form.get("id_conta_despesa"))
                id_descritivo = _inteiro(request.form.get("id_descritivo"))
                nome = " ".join((request.form.get("nome") or "").split())
                ativo = request.form.get("ativo") == "on" or not id_descritivo
                if not nome:
                    flash("Informe o descritivo.", "error")
                elif id_descritivo:
                    cur.execute(
                        """
                        UPDATE logistica_despesas_descritivos
                        SET nome = %s, ativo = %s, exige_anexo = %s, atualizado_em = NOW()
                        WHERE id_descritivo = %s AND cod_empresa = %s
                        """,
                        (nome[:80], ativo, exige_anexo, id_descritivo, cod_empresa),
                    )
                    conn.commit()
                    flash("Descritivo salvo.", "success")
                else:
                    cur.execute(
                        """
                        SELECT 1 FROM logistica_contas_despesas
                        WHERE id_conta_despesa = %s AND cod_empresa = %s
                        """,
                        (id_conta, cod_empresa),
                    )
                    if not cur.fetchone():
                        flash("Conta não encontrada.", "error")
                    else:
                        cur.execute(
                            """
                            INSERT INTO logistica_despesas_descritivos
                                (cod_empresa, id_conta_despesa, nome, ordem)
                            VALUES (%s, %s, %s,
                                    -- antes do "Geral" (ordem 1000), que fica sempre por último
                                    (SELECT COALESCE(max(ordem), 0) + 10
                                     FROM logistica_despesas_descritivos
                                     WHERE cod_empresa = %s AND id_conta_despesa = %s AND ordem < 1000))
                            """,
                            (cod_empresa, id_conta, nome[:80], cod_empresa, id_conta),
                        )
                        conn.commit()
                        flash(f"Descritivo {nome} incluído.", "success")

            elif acao == "excluir_descritivo":
                id_descritivo = _inteiro(request.form.get("id_descritivo"))
                cur.execute(
                    "SELECT 1 FROM logistica_despesas WHERE id_descritivo = %s LIMIT 1",
                    (id_descritivo,),
                )
                if cur.fetchone():
                    flash("Esse descritivo já foi usado em despesa: desmarque Ativo em vez de excluir.", "error")
                else:
                    cur.execute(
                        "DELETE FROM logistica_despesas_descritivos WHERE id_descritivo = %s AND cod_empresa = %s",
                        (id_descritivo, cod_empresa),
                    )
                    conn.commit()
                    flash("Descritivo excluído.", "success")

            return redirect(url_for("logistica.contas_despesas"))

        contas = _contas_e_descritivos(cur, cod_empresa)
    except Exception as e:
        conn.rollback()
        if "uq_logistica_despesas_descritivos_nome" in str(e):
            flash("Esse descritivo já existe nessa conta.", "error")
        else:
            flash(f"Erro ao salvar: {e}", "error")
        return redirect(url_for("logistica.contas_despesas"))
    finally:
        cur.close()
        conn.close()

    return render_template(
        "logistica/contas_despesas.html",
        nome_empresa=session.get("nome_empresa", ""),
        contas=contas,
        url_voltar=url_for("logistica.menu_despesas"),
    )


# ----------------------------- lançar -----------------------------

def _data_param(texto, padrao):
    try:
        return date.fromisoformat((texto or "").strip())
    except ValueError:
        return padrao


@logistica_bp.route("/despesas/lancar")
@permissao_obrigatoria("LOGISTICA", "LANCAR_DESPESAS", redirecionar_para="logistica.menu_despesas")
def lancar_despesas():
    cod_empresa = _empresa()
    data_sel = _data_param(request.args.get("data"), _hoje_br())
    # Filtro por conta (o número, 1 a 15), vindo do quadro "Resumo por conta".
    conta_sel = _inteiro(request.args.get("conta"))
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        if _garantir_contas_despesa(cur, cod_empresa):
            conn.commit()
        contas = _contas_e_descritivos(cur, cod_empresa)
        motoristas, cavalos, carretas = _veiculos_e_motoristas(cur, cod_empresa)
        filiais = _filiais_empresa(cur, cod_empresa)
        inicio_mes = data_sel.replace(day=1)
        proximo_mes = (inicio_mes + timedelta(days=32)).replace(day=1)
        if conta_sel:
            # Filtro por conta = o MÊS inteiro da conta, para fechar com o
            # "Resumo por conta" (que é do mês). Recortar só o dia em tela
            # mostrava 8 de 19 lançamentos.
            cur.execute(
                SQL_DESPESAS + """
                WHERE d.cod_empresa = %s AND d.data_despesa >= %s AND d.data_despesa < %s
                  AND c.numero = %s
                ORDER BY d.data_despesa, d.id_despesa
                """,
                (cod_empresa, inicio_mes, proximo_mes, conta_sel),
            )
        else:
            cur.execute(
                SQL_DESPESAS + """
                WHERE d.cod_empresa = %s AND d.data_despesa = %s
                ORDER BY d.id_despesa
                """,
                (cod_empresa, data_sel),
            )
        despesas = _anexar_arquivos(cur, cur.fetchall() or [])
        # Resumo do mês da data escolhida: um dia por linha, só os que têm
        # lançamento — é o que mostra de relance os dias já lançados.
        cur.execute(
            """
            SELECT data_despesa AS data, count(*) AS quantidade, sum(valor) AS total
            FROM logistica_despesas
            WHERE cod_empresa = %s AND data_despesa >= %s AND data_despesa < %s
            GROUP BY data_despesa
            ORDER BY data_despesa
            """,
            (cod_empresa, inicio_mes, proximo_mes),
        )
        resumo_mes = cur.fetchall() or []
        cur.execute(
            """
            SELECT c.numero, c.nome, count(*) AS quantidade, sum(d.valor) AS total
            FROM logistica_despesas d
            JOIN logistica_contas_despesas c ON c.id_conta_despesa = d.id_conta_despesa
            WHERE d.cod_empresa = %s AND d.data_despesa >= %s AND d.data_despesa < %s
            GROUP BY c.numero, c.nome
            ORDER BY c.numero
            """,
            (cod_empresa, inicio_mes, proximo_mes),
        )
        resumo_contas = cur.fetchall() or []
    finally:
        cur.close()
        conn.close()

    for r in resumo_mes:
        r["dia_semana"] = DIAS_SEMANA[r["data"].weekday()]
    for d in despesas:
        d["aprovada_em_br"] = _utc_para_br(d["aprovada_em"])
    resumo_qtd = sum(r["quantidade"] for r in resumo_mes)
    resumo_total = sum((r["total"] for r in resumo_mes), Decimal("0"))
    total = sum((d["valor"] for d in despesas), Decimal("0"))
    # O que a janela de edição precisa, em tipos que o JSON leva sem susto
    # (date viraria "Tue, 01 Dec…" e Decimal viraria texto).
    despesas_js = [
        {
            "id_despesa": d["id_despesa"],
            "data_despesa": d["data_despesa"].isoformat(),
            "valor": float(d["valor"]),
            "observacao": d["observacao"],
            "id_motorista": d["id_motorista"],
            "id_cavalo": d["id_cavalo"],
            "id_carreta": d["id_carreta"],
            "id_conta_despesa": d["id_conta_despesa"],
            "id_descritivo": d["id_descritivo"],
            "cod_filial": d["cod_filial"],
            "fornecedor_externo": d["fornecedor_externo"],
            "transportadora_propria": d["transportadora_propria"],
            "paga_por": d["paga_por"],
            "arquivos": [
                {k: a[k] for k in ("id_arquivo", "tipo", "url", "nome_original", "tamanho_bytes")}
                for a in d["arquivos"]
            ],
        }
        for d in despesas
    ]
    return render_template(
        "logistica/lancar_despesas.html",
        despesas_js=despesas_js,
        filiais=filiais,
        paga_por_opcoes=PAGA_POR_DESPESA,
        rotulo_paga_por=ROTULO_PAGA_POR,
        nome_empresa=session.get("nome_empresa", ""),
        data_sel=data_sel,
        data_anterior=data_sel - timedelta(days=1),
        data_proxima=data_sel + timedelta(days=1),
        dia_semana=DIAS_SEMANA[data_sel.weekday()],
        contas=contas,
        motoristas=motoristas,
        cavalos=cavalos,
        carretas=carretas,
        despesas=despesas,
        total=total,
        resumo_mes=resumo_mes,
        resumo_qtd=resumo_qtd,
        resumo_total=resumo_total,
        resumo_contas=resumo_contas,
        conta_sel=conta_sel,
        conta_sel_nome=next((f"{c['numero']} - {c['nome']}" for c in contas if c["numero"] == conta_sel),
                            str(conta_sel) if conta_sel else ""),
        nome_mes=f"{NOMES_MESES[data_sel.month - 1]}/{data_sel.year}",
        url_voltar=url_for("logistica.menu_despesas"),
    )


DIAS_SEMANA = ["Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira",
               "Sexta-feira", "Sábado", "Domingo"]


@logistica_bp.route("/api/despesas/sugestao")
@permissao_obrigatoria("LOGISTICA", "LANCAR_DESPESAS", redirecionar_para="logistica.menu_despesas")
def api_sugestao_despesa():
    """Cavalo e carreta do último lançamento do motorista — a despesa mais
    recente com algum dos dois e, sem nenhuma, o último carregamento."""
    id_motorista = _inteiro(request.args.get("id_motorista"))
    if not id_motorista:
        return {"ok": True, "id_cavalo": None, "id_carreta": None}
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute(
            """
            SELECT id_cavalo, id_carreta, 'despesa' AS origem FROM logistica_despesas
            WHERE cod_empresa = %s AND id_motorista = %s
              AND (id_cavalo IS NOT NULL OR id_carreta IS NOT NULL)
            ORDER BY data_despesa DESC, id_despesa DESC
            LIMIT 1
            """,
            (cod_empresa, id_motorista),
        )
        linha = cur.fetchone()
        if not linha:
            cur.execute(
                """
                SELECT id_cavalo, id_carreta, 'carregamento' AS origem FROM logistica_carregamentos
                WHERE cod_empresa = %s AND id_motorista = %s
                  AND (id_cavalo IS NOT NULL OR id_carreta IS NOT NULL)
                ORDER BY COALESCE(data_carregamento, data_pedido) DESC, id_carregamento DESC
                LIMIT 1
                """,
                (cod_empresa, id_motorista),
            )
            linha = cur.fetchone()
        linha = linha or {}
        return {"ok": True, "id_cavalo": linha.get("id_cavalo"),
                "id_carreta": linha.get("id_carreta"), "origem": linha.get("origem")}
    finally:
        cur.close()
        conn.close()


@logistica_bp.route("/despesas/salvar", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "LANCAR_DESPESAS", redirecionar_para="logistica.menu_despesas")
def salvar_despesa():
    """Inclui ou edita uma despesa. A tela envia por XMLHttpRequest e, na
    recusa, fica onde está com tudo o que foi digitado (lição da Drenagem)."""
    cod_empresa = _empresa()
    form = request.form

    def falhar(mensagem, campo=None, status=400):
        return {"ok": False, "erro": mensagem, "campo": campo}, status

    id_despesa = _inteiro(form.get("id_despesa"))
    try:
        data_despesa = date.fromisoformat((form.get("data_despesa") or "").strip())
    except ValueError:
        return falhar("Informe a data.", "data_despesa")
    if data_despesa > _hoje_br():
        return falhar("A data da despesa não pode ser futura.", "data_despesa")

    id_motorista = _inteiro(form.get("id_motorista"))
    id_cavalo = _inteiro(form.get("id_cavalo"))
    id_carreta = _inteiro(form.get("id_carreta"))
    id_conta = _inteiro(form.get("id_conta_despesa"))
    id_descritivo = _inteiro(form.get("id_descritivo"))
    observacao = " ".join((form.get("observacao") or "").split())[:300] or None
    valor = _decimal_br(form.get("valor"))
    remover = {int(x) for x in form.getlist("remover_arquivo") if str(x).isdigit()}
    # Onde foi feita: exatamente uma das três — posto, transportadora própria
    # ou fornecedor externo. A tela já desmarca as outras; aqui, mais de uma
    # é recusada em vez de escolher uma por palpite.
    fornecedor_externo = form.get("fornecedor_externo") == "1"
    transportadora_propria = form.get("transportadora_propria") == "1"
    paga_por = (form.get("paga_por") or "").strip().upper()
    cod_filial = _inteiro(form.get("cod_filial"))

    if not id_motorista:
        return falhar("Escolha o motorista.", "id_motorista")
    if not id_conta:
        return falhar("Escolha a conta de despesa.", "id_conta_despesa")
    if valor is None or valor <= 0:
        return falhar("Informe um valor maior que zero.", "valor")
    if paga_por not in ROTULO_PAGA_POR:
        return falhar("Informe quem pagou a despesa: Motorista ou Empresa.", "paga_por")
    marcados = (cod_filial is not None) + fornecedor_externo + transportadora_propria
    if marcados == 0:
        return falhar("Informe onde foi feita a despesa: escolha o posto, Transportadora própria ou Fornecedor externo.", "cod_filial")
    if marcados > 1:
        return falhar("Escolha só uma: o posto, Transportadora própria ou Fornecedor externo.", "cod_filial")

    arquivos = [a for a in request.files.getlist("arquivos") if a and a.filename]
    classificados = []
    for a in arquivos:
        tipo = _tipo_arquivo_despesa(a.filename)
        if tipo is None:
            return falhar(f"Formato não aceito em '{a.filename}'. Envie foto (jpg, png, webp, heic) ou PDF.")
        classificados.append((a, tipo))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    uploads = []
    try:
        # Tudo o que veio da tela é conferido contra a empresa.
        def existe(tabela, pk, valor_id):
            if not valor_id:
                return True
            cur.execute(f"SELECT 1 FROM {tabela} WHERE {pk} = %s AND cod_empresa = %s", (valor_id, cod_empresa))
            return cur.fetchone() is not None

        if not existe("logistica_motoristas", "id_motorista", id_motorista):
            return falhar("Motorista não encontrado.", "id_motorista")
        if not existe("logistica_cavalos", "id_cavalo", id_cavalo):
            return falhar("Cavalo não encontrado.", "id_cavalo")
        if not existe("logistica_carretas", "id_carreta", id_carreta):
            return falhar("Carreta não encontrada.", "id_carreta")
        if cod_filial is not None:
            cur.execute("SELECT 1 FROM filiais WHERE cod_empresa = %s AND cod_filial = %s", (cod_empresa, cod_filial))
            if not cur.fetchone():
                return falhar("Posto não encontrado.", "cod_filial")

        cur.execute(
            """
            SELECT c.id_conta_despesa, c.exige_anexo,
                   EXISTS (SELECT 1 FROM logistica_despesas_descritivos d
                           WHERE d.id_conta_despesa = c.id_conta_despesa AND d.ativo) AS tem_descritivo
            FROM logistica_contas_despesas c
            WHERE c.id_conta_despesa = %s AND c.cod_empresa = %s
            """,
            (id_conta, cod_empresa),
        )
        conta = cur.fetchone()
        if not conta:
            return falhar("Conta de despesa não encontrada.", "id_conta_despesa")
        exige_anexo = conta["exige_anexo"]
        if id_descritivo:
            cur.execute(
                """
                SELECT exige_anexo FROM logistica_despesas_descritivos
                WHERE id_descritivo = %s AND id_conta_despesa = %s AND cod_empresa = %s
                """,
                (id_descritivo, id_conta, cod_empresa),
            )
            descritivo = cur.fetchone()
            if not descritivo:
                return falhar("O descritivo não é dessa conta.", "id_descritivo")
            exige_anexo = exige_anexo and descritivo["exige_anexo"]
        elif conta["tem_descritivo"]:
            return falhar("Escolha o descritivo.", "id_descritivo")

        if id_despesa:
            cur.execute(
                "SELECT aprovada FROM logistica_despesas WHERE id_despesa = %s AND cod_empresa = %s FOR UPDATE",
                (id_despesa, cod_empresa),
            )
            atual = cur.fetchone()
            if not atual:
                return falhar("Despesa não encontrada (pode ter sido excluída).", status=404)
            if atual["aprovada"]:
                # O que foi aprovado fica como estava na aprovação.
                return falhar("Esta despesa já foi aprovada e não pode ser alterada. "
                              "Peça a quem aprovou para tirar a aprovação.", status=403)

        # Anexo é obrigatório quando a conta E o descritivo estão marcados em
        # Contas de Despesa. Na edição contam os que ficam mais os que chegam.
        restantes = 0
        if id_despesa:
            cur.execute(
                """
                SELECT count(*) AS n FROM logistica_despesas_arquivos
                WHERE id_despesa = %s AND NOT (id_arquivo = ANY(%s))
                """,
                (id_despesa, list(remover)),
            )
            restantes = cur.fetchone()["n"]
        if exige_anexo and restantes + len(classificados) == 0:
            return falhar("Anexe o comprovante: tire uma foto ou escolha uma imagem ou PDF.", "anexos")

        # Envio ao Storage antes de gravar; se algo falhar, os já enviados saem.
        try:
            for a, tipo in classificados:
                if tipo == "pdf":
                    with preparar_pdf_reduzido(a, a.filename, True) as (caminho, tamanho, tamanho_orig, _r):
                        with open(caminho, "rb") as fh:
                            nome_storage = storage_upload(fh, a.filename, cod_empresa, bucket=BUCKET_DESPESAS)
                    uploads.append(("pdf", nome_storage, a.filename, tamanho, tamanho_orig))
                else:
                    with preparar_foto_reduzida(a, a.filename, None, "", carimbar=False) as resultado:
                        caminho, nome_arquivo = resultado[0], resultado[1]
                        tamanho = os.path.getsize(caminho)
                        with open(caminho, "rb") as fh:
                            nome_storage = storage_upload(fh, nome_arquivo, cod_empresa, bucket=BUCKET_DESPESAS)
                    uploads.append(("imagem", nome_storage, a.filename, tamanho, None))
        except Exception as e:
            for u in uploads:
                storage_deletar(u[1], bucket=BUCKET_DESPESAS)
            uploads = []
            return falhar(f"Erro ao enviar o anexo: {e}", status=500)

        id_usuario = session.get("id_usuario")
        if id_despesa:
            cur.execute(
                """
                UPDATE logistica_despesas
                SET data_despesa = %s, id_motorista = %s, id_cavalo = %s, id_carreta = %s,
                    id_conta_despesa = %s, id_descritivo = %s, valor = %s, observacao = %s,
                    cod_filial = %s, fornecedor_externo = %s, transportadora_propria = %s,
                    paga_por = %s, atualizado_em = NOW()
                WHERE id_despesa = %s AND cod_empresa = %s
                """,
                (data_despesa, id_motorista, id_cavalo, id_carreta, id_conta, id_descritivo,
                 valor, observacao, cod_filial, fornecedor_externo, transportadora_propria,
                 paga_por, id_despesa, cod_empresa),
            )
        else:
            cur.execute(
                """
                INSERT INTO logistica_despesas
                    (cod_empresa, data_despesa, id_motorista, id_cavalo, id_carreta,
                     id_conta_despesa, id_descritivo, valor, observacao, id_usuario,
                     cod_filial, fornecedor_externo, transportadora_propria, paga_por)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id_despesa
                """,
                (cod_empresa, data_despesa, id_motorista, id_cavalo, id_carreta,
                 id_conta, id_descritivo, valor, observacao, id_usuario,
                 cod_filial, fornecedor_externo, transportadora_propria, paga_por),
            )
            id_despesa = cur.fetchone()["id_despesa"]

        removidos = []
        if remover:
            cur.execute(
                """
                DELETE FROM logistica_despesas_arquivos
                WHERE id_despesa = %s AND cod_empresa = %s AND id_arquivo = ANY(%s)
                RETURNING arquivo
                """,
                (id_despesa, cod_empresa, list(remover)),
            )
            removidos = [r["arquivo"] for r in cur.fetchall() or []]

        for tipo, nome_storage, nome_original, tamanho, tamanho_orig in uploads:
            cur.execute(
                """
                INSERT INTO logistica_despesas_arquivos
                    (id_despesa, cod_empresa, tipo, arquivo, nome_original,
                     tamanho_bytes, tamanho_original_bytes)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (id_despesa, cod_empresa, tipo, nome_storage, nome_original[:200], tamanho, tamanho_orig),
            )

        conn.commit()
    except Exception as e:
        conn.rollback()
        for u in uploads:
            storage_deletar(u[1], bucket=BUCKET_DESPESAS)
        return falhar(f"Erro ao gravar a despesa: {e}", status=500)
    finally:
        cur.close()
        conn.close()

    # Do Storage só depois do commit: nunca apagar arquivo de gravação revertida.
    for caminho in removidos:
        storage_deletar(caminho, bucket=BUCKET_DESPESAS)

    flash("Despesa gravada.", "success")
    return {"ok": True, "url": url_for("logistica.lancar_despesas", data=data_despesa.isoformat())}


@logistica_bp.route("/despesas/<int:id_despesa>/excluir", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "LANCAR_DESPESAS", redirecionar_para="logistica.menu_despesas")
def excluir_despesa(id_despesa):
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    data_volta = None
    arquivos = []
    try:
        cur.execute(
            "SELECT aprovada, data_despesa FROM logistica_despesas WHERE id_despesa = %s AND cod_empresa = %s FOR UPDATE",
            (id_despesa, cod_empresa),
        )
        atual = cur.fetchone()
        if atual and atual["aprovada"]:
            conn.rollback()
            flash("Esta despesa já foi aprovada e não pode ser excluída. Peça a quem aprovou para tirar a aprovação.", "error")
            return redirect(url_for("logistica.lancar_despesas", data=atual["data_despesa"].isoformat(),
                                    conta=_inteiro(request.form.get("conta"))))
        cur.execute(
            "SELECT arquivo FROM logistica_despesas_arquivos WHERE id_despesa = %s AND cod_empresa = %s",
            (id_despesa, cod_empresa),
        )
        arquivos = [r["arquivo"] for r in cur.fetchall() or []]
        cur.execute(
            """
            DELETE FROM logistica_despesas WHERE id_despesa = %s AND cod_empresa = %s
            RETURNING data_despesa
            """,
            (id_despesa, cod_empresa),
        )
        linha = cur.fetchone()
        conn.commit()
    finally:
        cur.close()
        conn.close()

    if linha:
        data_volta = linha["data_despesa"].isoformat()
        for caminho in arquivos:
            storage_deletar(caminho, bucket=BUCKET_DESPESAS)
        flash("Despesa excluída.", "success")
    else:
        flash("Despesa não encontrada.", "error")
    return redirect(url_for("logistica.lancar_despesas", data=data_volta or request.form.get("data"),
                            conta=_inteiro(request.form.get("conta"))))


# ----------------------------- consultar -----------------------------

NOMES_MESES = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho",
               "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]


@logistica_bp.route("/despesas/consultar")
@permissao_obrigatoria("LOGISTICA", "CONSULTAR_DESPESAS", redirecionar_para="logistica.menu_despesas")
def consultar_despesas():
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        ano = _inteiro(request.args.get("ano"))
        mes = _inteiro(request.args.get("mes"))
        if not ano:
            # Sem filtro na URL: o último mês com despesa (ou o atual).
            cur.execute(
                "SELECT max(data_despesa) AS ultima FROM logistica_despesas WHERE cod_empresa = %s",
                (cod_empresa,),
            )
            ultima = (cur.fetchone() or {}).get("ultima") or _hoje_br()
            ano, mes = ultima.year, ultima.month
        if not mes or not 1 <= mes <= 12:
            mes = None

        # Período por datas (de/ate), escolhido nos campos de data. Só vale com
        # periodo=1: os campos vêm sempre preenchidos com o mês, e sem a marca
        # qualquer troca de filtro viraria período sem o usuário pedir.
        # Fica até o botão Limpar (ou até mexer no mês/ano/setas).
        de = ate = None
        if request.args.get("periodo") == "1":
            de = _data_param(request.args.get("de"), None)
            ate = _data_param(request.args.get("ate"), None)
            if de and ate and de > ate:
                de, ate = ate, de
            if not (de and ate):
                de = ate = None

        filtros = {
            "id_motorista": _inteiro(request.args.get("id_motorista")),
            "id_cavalo": _inteiro(request.args.get("id_cavalo")),
            "id_carreta": _inteiro(request.args.get("id_carreta")),
            "id_conta_despesa": _inteiro(request.args.get("id_conta_despesa")),
        }

        # Local: "" todos, "E" fornecedor externo, "T" transportadora própria, número = posto.
        local = (request.args.get("local") or "").strip().upper()

        if de:
            condicoes = ["d.cod_empresa = %s", "d.data_despesa BETWEEN %s AND %s"]
            params = [cod_empresa, de, ate]
        else:
            condicoes = ["d.cod_empresa = %s", "EXTRACT(YEAR FROM d.data_despesa) = %s"]
            params = [cod_empresa, ano]
        if local == "E":
            condicoes.append("d.fornecedor_externo")
        elif local == "T":
            condicoes.append("d.transportadora_propria")
        elif local.isdigit():
            condicoes.append("d.cod_filial = %s")
            params.append(int(local))
        else:
            local = ""
        paga_por = (request.args.get("paga_por") or "").strip().upper()
        if paga_por in ROTULO_PAGA_POR:
            condicoes.append("d.paga_por = %s")
            params.append(paga_por)
        else:
            paga_por = ""
        if mes and not de:
            condicoes.append("EXTRACT(MONTH FROM d.data_despesa) = %s")
            params.append(mes)
        for campo, valor in filtros.items():
            if valor:
                condicoes.append(f"d.{campo} = %s")
                params.append(valor)

        cur.execute(
            SQL_DESPESAS + " WHERE " + " AND ".join(condicoes)
            + " ORDER BY d.data_despesa, d.id_despesa",
            params,
        )
        despesas = _anexar_arquivos(cur, cur.fetchall() or [])

        contas = _contas_e_descritivos(cur, cod_empresa)
        motoristas, cavalos, carretas = _veiculos_e_motoristas(cur, cod_empresa)
        filiais = _filiais_empresa(cur, cod_empresa)
    finally:
        cur.close()
        conn.close()

    # Agrupado por dia (com subtotal) e resumo por conta e por motorista.
    dias = []
    for d in despesas:
        if not dias or dias[-1]["data"] != d["data_despesa"]:
            dias.append({"data": d["data_despesa"], "dia_semana": DIAS_SEMANA[d["data_despesa"].weekday()],
                         "linhas": [], "total": Decimal("0")})
        dias[-1]["linhas"].append(d)
        dias[-1]["total"] += d["valor"]

    total = sum((d["valor"] for d in despesas), Decimal("0"))

    # Tudo o que está na URL agora — os cliques em conta/motorista somam o seu
    # filtro a isso, sem perder o período nem os demais filtros.
    atuais = {"ano": ano, "mes": mes or ""}
    if de:
        atuais.update(periodo="1", de=de.isoformat(), ate=ate.isoformat())
    for k, v in filtros.items():
        if v:
            atuais[k] = v
    local_arg = (request.args.get("local") or "").strip().upper()
    if local_arg:
        atuais["local"] = local_arg
    if (request.args.get("paga_por") or "").strip().upper() in ROTULO_PAGA_POR:
        atuais["paga_por"] = request.args.get("paga_por").strip().upper()

    def url_com(**mudancas):
        """URL da consulta com os filtros atuais trocados por `mudancas`
        (valor None tira o filtro)."""
        args = dict(atuais)
        for k, v in mudancas.items():
            if v is None:
                args.pop(k, None)
            else:
                args[k] = v
        return url_for("logistica.consultar_despesas", **args)

    def url_alternar(campo, valor):
        # Clicar no que já está filtrado tira o filtro.
        return url_com(**{campo: None if filtros[campo] == valor else valor})

    resumo_contas = {}
    for d in despesas:
        chave = (d["conta_numero"], d["conta_nome"], d["id_conta_despesa"])
        resumo_contas[chave] = resumo_contas.get(chave, Decimal("0")) + d["valor"]
    resumo_contas = [
        {"numero": n, "nome": nome, "id": id_conta, "valor": v,
         "pct": float(v / total * 100) if total else 0,
         "url": url_alternar("id_conta_despesa", id_conta),
         "atual": filtros["id_conta_despesa"] == id_conta}
        for (n, nome, id_conta), v in sorted(resumo_contas.items())
    ]

    resumo_motoristas = {}
    for d in despesas:
        chave = (d["motorista"] or "(sem motorista)", d["id_motorista"])
        resumo_motoristas[chave] = resumo_motoristas.get(chave, Decimal("0")) + d["valor"]
    resumo_motoristas = sorted(
        ({"nome": n, "id": id_m, "valor": v,
          "url": url_alternar("id_motorista", id_m) if id_m else None,
          "atual": bool(id_m) and filtros["id_motorista"] == id_m}
         for (n, id_m), v in resumo_motoristas.items()),
        key=lambda r: -r["valor"],
    )
    # Os mesmos cliques nas células da grade de lançamentos.
    for d in despesas:
        d["aprovada_em_br"] = _utc_para_br(d["aprovada_em"])
        d["url_conta"] = url_alternar("id_conta_despesa", d["id_conta_despesa"])
        d["url_motorista"] = url_alternar("id_motorista", d["id_motorista"]) if d["id_motorista"] else None

    # Datas sugeridas nos campos: o mês escolhido (ou o ano, com mês "Todos").
    if de:
        campo_de, campo_ate = de, ate
    elif mes:
        campo_de = date(ano, mes, 1)
        campo_ate = (campo_de + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    else:
        campo_de, campo_ate = date(ano, 1, 1), date(ano, 12, 31)

    # Setas: mês ← → (a virada do ano acompanha); sem mês, só o ano anda.
    if mes:
        anterior = (ano - 1, 12) if mes == 1 else (ano, mes - 1)
        proximo = (ano + 1, 1) if mes == 12 else (ano, mes + 1)
    else:
        anterior, proximo = (ano - 1, None), (ano + 1, None)
    extras = {k: v for k, v in filtros.items() if v}
    if local:
        extras["local"] = local
    if paga_por:
        extras["paga_por"] = paga_por

    # Por quem pagou: o que o motorista pagou do bolso é o que a empresa lhe deve.
    resumo_paga_por = []
    for chave, rotulo in PAGA_POR_DESPESA:
        valor_pp = sum((d["valor"] for d in despesas if d["paga_por"] == chave), Decimal("0"))
        if valor_pp:
            resumo_paga_por.append({"nome": rotulo, "valor": valor_pp})

    return render_template(
        "logistica/consultar_despesas.html",
        nome_empresa=session.get("nome_empresa", ""),
        ano=ano,
        mes=mes,
        nomes_meses=NOMES_MESES,
        url_anterior=url_for("logistica.consultar_despesas", ano=anterior[0], mes=anterior[1] or "", **extras),
        url_proximo=url_for("logistica.consultar_despesas", ano=proximo[0], mes=proximo[1] or "", **extras),
        periodo_ativo=bool(de),
        campo_de=campo_de,
        campo_ate=campo_ate,
        # Limpar o período: volta ao mês/ano, mantendo os outros filtros.
        url_limpar_periodo=url_com(periodo=None, de=None, ate=None),
        url_limpar_filtros=url_for("logistica.consultar_despesas", **{
            k: v for k, v in atuais.items() if k in ("ano", "mes", "periodo", "de", "ate")}),
        filtros=filtros,
        local=local,
        filiais=filiais,
        paga_por=paga_por,
        paga_por_opcoes=PAGA_POR_DESPESA,
        rotulo_paga_por=ROTULO_PAGA_POR,
        resumo_paga_por=resumo_paga_por,
        contas=contas,
        motoristas=motoristas,
        cavalos=cavalos,
        carretas=carretas,
        dias=dias,
        total=total,
        qtd=len(despesas),
        resumo_contas=resumo_contas,
        resumo_motoristas=resumo_motoristas,
        pode_lancar=_pode("LANCAR_DESPESAS"),
        pode_aprovar=_pode("APROVAR_DESPESAS"),
        qtd_aprovadas=sum(1 for d in despesas if d["aprovada"]),
        total_aprovado=sum((d["valor"] for d in despesas if d["aprovada"]), Decimal("0")),
        url_voltar=url_for("logistica.menu_despesas"),
    )


# ----------------------------- aprovação -----------------------------

@logistica_bp.route("/despesas/<int:id_despesa>/aprovar", methods=["POST"])
@permissao_obrigatoria("LOGISTICA", "APROVAR_DESPESAS", redirecionar_para="logistica.menu_despesas")
def aprovar_despesa(id_despesa):
    """Marca ou desmarca a aprovação (checkbox da Consultar). JSON."""
    cod_empresa = _empresa()
    aprovar = (request.get_json(silent=True) or {}).get("aprovada") is True
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute(
            """
            UPDATE logistica_despesas
               SET aprovada = %s,
                   aprovada_em = CASE WHEN %s THEN now() ELSE NULL END,
                   id_usuario_aprovou = CASE WHEN %s THEN %s ELSE NULL END,
                   nome_aprovou = CASE WHEN %s THEN %s ELSE NULL END,
                   atualizado_em = now()
             WHERE id_despesa = %s AND cod_empresa = %s
            RETURNING aprovada, aprovada_em, nome_aprovou
            """,
            (aprovar, aprovar, aprovar, session["id_usuario"], aprovar,
             session.get("nome_usuario") or "", id_despesa, cod_empresa),
        )
        linha = cur.fetchone()
        conn.commit()
    finally:
        cur.close()
        conn.close()
    if not linha:
        return {"ok": False, "erro": "Despesa não encontrada (pode ter sido excluída)."}, 404
    return {
        "ok": True,
        "aprovada": linha["aprovada"],
        # now() do banco é UTC; a tela mostra a hora daqui.
        "quando": _utc_para_br(linha["aprovada_em"]).strftime("%d/%m/%Y %H:%M") if linha["aprovada_em"] else "",
        "nome": linha["nome_aprovou"] or "",
    }


def _utc_para_br(momento):
    if not momento:
        return momento
    return momento.replace(tzinfo=ZoneInfo("UTC")).astimezone(ZoneInfo("America/Recife")).replace(tzinfo=None)


@logistica_bp.route("/despesas/aprovadores", methods=["GET", "POST"])
@permissao_obrigatoria("LOGISTICA", "APROVADORES_DESPESAS", redirecionar_para="logistica.menu_despesas")
def aprovadores_despesas():
    """Quem pode aprovar despesas: liga/desliga LOGISTICA/APROVAR_DESPESAS
    por usuário da empresa. Marcar também dá o acesso à Consultar Despesas
    (é nela que se aprova)."""
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        if request.method == "POST":
            id_usuario = _inteiro(request.form.get("id_usuario"))
            marcar = request.form.get("aprovador") == "1"
            cur.execute(
                """
                SELECT u.nome FROM usuarios u
                JOIN usuarios_empresas ue ON ue.id_usuario = u.id_usuario AND ue.cod_empresa = %s
                WHERE u.id_usuario = %s
                """,
                (cod_empresa, id_usuario),
            )
            usuario = cur.fetchone()
            if not usuario:
                flash("Usuário não encontrado nesta empresa.", "error")
            else:
                opcoes = (["MENU", "MENU_DESPESAS", "CONSULTAR_DESPESAS", "APROVAR_DESPESAS"]
                          if marcar else ["APROVAR_DESPESAS"])
                for opcao in opcoes:
                    cur.execute(
                        """
                        INSERT INTO usuarios_permissoes (id_usuario, cod_empresa, sistema, opcao, ativo)
                        VALUES (%s, %s, 'LOGISTICA', %s, %s)
                        ON CONFLICT (id_usuario, cod_empresa, sistema, opcao) DO UPDATE SET ativo = EXCLUDED.ativo
                        """,
                        (id_usuario, cod_empresa, opcao, marcar),
                    )
                conn.commit()
                flash(f"{usuario['nome']} {'agora aprova' if marcar else 'não aprova mais'} despesas.", "success")
            return redirect(url_for("logistica.aprovadores_despesas"))

        cur.execute(
            """
            SELECT u.id_usuario, u.nome, u.email, u.tipo_global,
                   EXISTS (SELECT 1 FROM usuarios_permissoes p
                           WHERE p.id_usuario = u.id_usuario AND p.cod_empresa = %s
                             AND p.sistema = 'LOGISTICA' AND p.opcao = 'APROVAR_DESPESAS' AND p.ativo) AS aprovador
            FROM usuarios u
            JOIN usuarios_empresas ue ON ue.id_usuario = u.id_usuario AND ue.cod_empresa = %s
            WHERE u.ativo AND COALESCE(ue.ativo, true)
            ORDER BY aprovador DESC, u.nome
            """,
            (cod_empresa, cod_empresa),
        )
        usuarios = cur.fetchall() or []
    finally:
        cur.close()
        conn.close()

    return render_template(
        "logistica/aprovadores_despesas.html",
        nome_empresa=session.get("nome_empresa", ""),
        usuarios=usuarios,
        url_voltar=url_for("logistica.menu_despesas"),
    )
