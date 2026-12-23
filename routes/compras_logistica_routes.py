"""Operações → Compras → Compras em Logística.

Acompanhar Carregamentos visto por Compras: nasceu como cópia da tela da
Logística (23/12/2026) e é separada dela de propósito — rotas, consulta e
templates próprios (templates/compras_logistica/) —, para mudar aqui sem mexer
lá. É SÓ CONSULTA (decisão do cliente, 23/12/2026): lista, filtros e o detalhe
de cada carregamento; nenhuma rota daqui altera o carregamento — a
lista só anota quando o usuário viu cada um e a ciência dos pedidos alterados. Estágio, QR Code e
comprovante se mudam na Logística.

Da Logística vêm só as regras que não podem divergir sobre o mesmo dado: a
lista dos estágios, o que é "pago" e a leitura dos arquivos.
"""
from datetime import date, timedelta

from flask import flash, redirect, render_template, request, session, url_for
from psycopg2.extras import RealDictCursor

from db import get_connection
from routes.logistica_routes import (
    COLUNAS_TANQUES,
    ESTAGIOS_CARREGAMENTO,
    ESTAGIO_FINALIZADO,
    NOMES_ESTAGIO,
    SQL_PAGO,
    TIPOS_FRETE,
    _anexar_estagios,
    _codigos_postos,
    _comprovantes_gerais,
    _comprovantes_por_filial,
    _data_iso,
    _empresa,
    _historico_estagios,
    _hoje_br,
    _inteiro,
    _itens_do_carregamento,
    _montar_folha,
    _precos_na_data,
    _qrcodes_por_filial,
    _utc_para_br,
)
from routes.operacoes_routes import operacoes_bp, recalcular_status_compra, url_voltar_compras
from security_helpers import (
    permissao_obrigatoria,
    usuario_eh_superusuario,
    usuario_filiais_ativas,
    usuario_tem_permissao,
)
from services.alteracoes_carregamento_service import alteracoes, anexar_alteracoes, dar_ciencia, ler_vistos
from services.compras_da_logistica_service import SITUACOES, conferir_dias, gravar_dia, situacao_dos_envios

OPCAO = "COMPRAS_ACOMPANHAR_CARREGAMENTOS"
MAX_DIAS_PERIODO = 400


@operacoes_bp.route("/compras-logistica/menu")
@permissao_obrigatoria("OPERACOES", OPCAO, redirecionar_para="operacoes.menu_operacoes")
def menu_compras_logistica():
    return render_template(
        "compras_logistica/menu.html",
        cod_empresa=session.get("cod_empresa", ""),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_voltar_compras(),
        texto_voltar="← Voltar",
    )


def _periodo_da_url():
    """(de, até) da URL: sem data, hoje; invertidas são trocadas."""
    de = _data_iso(request.args.get("de")) or _hoje_br()
    ate = _data_iso(request.args.get("ate")) or de
    if de > ate:
        de, ate = ate, de
    return de, min(ate, de + timedelta(days=MAX_DIAS_PERIODO))


def _lista_carregamentos(cur, cod_empresa, ano, mes, estagio=None, so_andamento=False, periodo=None):
    """Carregamentos do mês do pedido ou, com `periodo` (de, até), dos pedidos
    entre as duas datas. so_andamento: só os não finalizados."""
    filtros = ["AND EXTRACT(YEAR FROM c.data_pedido) = %s",
               "AND EXTRACT(MONTH FROM c.data_pedido) = %s"]
    params = [cod_empresa, ano, mes]
    if periodo:
        filtros = ["AND c.data_pedido BETWEEN %s AND %s"]
        params = [cod_empresa, *periodo]
    if so_andamento:
        filtros.append(f"AND c.estagio <> {ESTAGIO_FINALIZADO}")
    if estagio:
        filtros.append("AND c.estagio = %s")
        params.append(estagio)
    cur.execute(f"""
        SELECT
            c.id_carregamento, c.numero, c.data_pedido, c.data_carregamento, c.situacao,
            c.estagio, c.estagio_em, c.nome_estagio, c.impresso_em, c.nome_impresso,
            (SELECT COUNT(*) FROM logistica_carregamentos_qrcodes q
              WHERE q.id_carregamento = c.id_carregamento AND q.imagem IS NOT NULL) AS qtd_qr_img,
            (SELECT COUNT(*) FROM logistica_carregamentos_qrcodes q
              WHERE q.id_carregamento = c.id_carregamento AND q.texto IS NOT NULL) AS qtd_qr_txt,
            c.pago_forcado,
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
    _anexar_estagios(cur, lista)
    return lista


def _detalhar(cur, cod_empresa, ids):
    """Os dados da folha de Imprimir Carregamentos, na ordem de `ids`."""
    if not ids:
        return []
    cur.execute("""
        SELECT c.id_carregamento, c.numero, c.situacao, c.data_pedido, c.data_carregamento,
               c.base, c.terminal, c.tipo_frete, c.observacao,
               cv.placa AS cavalo, ca.placa AS carreta, m.nome AS motorista,
               f.nome_fornecedor AS distribuidora, COALESCE(t.nome_curto, t.nome) AS transportadora
        FROM logistica_carregamentos c
        LEFT JOIN logistica_cavalos cv ON cv.id_cavalo = c.id_cavalo
        LEFT JOIN logistica_carretas ca ON ca.id_carreta = c.id_carreta
        LEFT JOIN logistica_motoristas m ON m.id_motorista = c.id_motorista
        LEFT JOIN fornecedores_combustiveis f ON f.id_fornecedor = c.id_fornecedor
        LEFT JOIN logistica_transportadoras t ON t.id_transportadora = c.id_transportadora
        WHERE c.cod_empresa = %s AND c.id_carregamento = ANY(%s)
    """, (cod_empresa, ids))
    por_id = {r["id_carregamento"]: r for r in cur.fetchall()}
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
    return [_montar_folha(por_id[i], itens.get(i, [])) for i in ids if i in por_id]


def _em_andamento(cur, cod_empresa):
    """Carregamentos fechados ainda não finalizados, de qualquer mês, por estágio."""
    cur.execute("""
        SELECT estagio, COUNT(*) AS qtd
        FROM logistica_carregamentos
        WHERE cod_empresa = %s AND situacao = 'FECHADO' AND estagio <> 7
        GROUP BY estagio
    """, (cod_empresa,))
    return {r["estagio"]: r["qtd"] for r in cur.fetchall()}


@operacoes_bp.route("/compras-logistica/carregamentos")
@permissao_obrigatoria("OPERACOES", OPCAO, redirecionar_para="operacoes.menu_operacoes")
def compras_logistica_acompanhar():
    cod_empresa = _empresa()
    hoje = _hoje_br()
    try:
        ano = int(request.args.get("ano") or hoje.year)
        mes = int(request.args.get("mes") or hoje.month)
    except ValueError:
        ano, mes = hoje.year, hoje.month
    if not 1 <= mes <= 12:
        mes = hoje.month
    estagio = _inteiro(request.args.get("estagio") or "")
    if estagio not in NOMES_ESTAGIO:
        estagio = None
    # "Não finalizados", como em Montar: abre marcada; desmarcada mostra todos
    # (f=1 diz que o formulário foi enviado). Estágio escolhido no filtro vale
    # sozinho — senão "7 · Finalizado" com a caixa marcada nunca mostraria nada.
    ver_andamento = bool(request.args.get("andamento")) if request.args.get("f") else True

    # As datas vêm sugeridas com hoje, mas só filtram com periodo=1 (mexeu numa
    # data, nas setas dela ou em Filtrar); mexer no mês/ano volta ao mês.
    por_periodo = request.args.get("periodo") == "1"
    de, ate = _periodo_da_url() if por_periodo else (hoje, hoje)

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        lista = _lista_carregamentos(cur, cod_empresa, ano, mes, estagio=estagio,
                                     so_andamento=ver_andamento and not estagio,
                                     periodo=(de, ate) if por_periodo else None)
        em_andamento = _em_andamento(cur, cod_empresa)
        detalhes = _detalhar(cur, cod_empresa, [c["id_carregamento"] for c in lista])
        anexar_alteracoes(cur, cod_empresa, session["id_usuario"], lista)
        envios, dias_reenviar = situacao_dos_envios(cur, cod_empresa, [c["id_carregamento"] for c in lista])
        for c in lista + detalhes:
            envio = envios.get(c["id_carregamento"])
            c["envio"] = envio and {**envio, "em": _utc_para_br(envio["em"])}
        sinais = {c["id_carregamento"]: c for c in lista}
        for d in detalhes:      # o mesmo sinal da lista
            d["alteracoes_novas"] = sinais[d["id_carregamento"]]["alteracoes_novas"]
            d["ciencia_br"] = sinais[d["id_carregamento"]]["ciencia_br"]
        conn.commit()
    finally:
        cur.close()
        conn.close()

    return render_template(
        "compras_logistica/acompanhar_carregamentos.html",
        nome_empresa=session.get("nome_empresa", ""),
        carregamentos=lista,
        em_andamento=em_andamento,
        detalhes=detalhes,
        estagios=ESTAGIOS_CARREGAMENTO,
        nomes_estagio=NOMES_ESTAGIO,
        estagio=estagio,
        ver_andamento=ver_andamento,
        por_periodo=por_periodo,
        de=de,
        ate=ate,
        um_dia=timedelta(days=1),
        dias_reenviar=dias_reenviar,
        # dia sugerido no botão de Compras de Operações
        dia_compras=ate if por_periodo else max((c["data_pedido"] for c in lista if c["data_pedido"]), default=hoje),
        ano=ano,
        mes=mes,
        anos=sorted(set(range(hoje.year - 2, hoje.year + 2)) | {ano}),
        total_volume=sum(float(c["volume"]) for c in lista),
        total_valor=sum(float(c["valor"] or 0) for c in lista),
        url_voltar=url_for("operacoes.menu_compras_logistica"),
    )


def _pode_lancar_compra():
    """A mesma permissão de Informar Compras."""
    return usuario_eh_superusuario() or usuario_tem_permissao(
        session["id_usuario"], _empresa(), "OPERACOES", "INFORMAR_MEDICOES")


def _html_conferencia(r, dia, aviso="", erro=""):
    return render_template("compras_logistica/_conferencia_compras.html", r=r, dia=dia, nomes=SITUACOES,
                           pode_lancar=_pode_lancar_compra(), aviso=aviso, erro=erro)


@operacoes_bp.route("/compras-logistica/compras", methods=["GET", "POST"])
@permissao_obrigatoria("OPERACOES", OPCAO, redirecionar_para="operacoes.menu_operacoes")
def compras_logistica_compras():
    """Pedidos do dia × compras de Operações: GET confere, POST grava o conferido."""
    dados = (request.get_json(silent=True) or {}) if request.method == "POST" else request.args
    try:
        dia = date.fromisoformat(str(dados.get("data") or ""))
    except ValueError:
        return "Data inválida.", 400
    if request.method == "POST" and not _pode_lancar_compra():
        return "Você não tem permissão para lançar compras.", 403
    cod_empresa = _empresa()
    filiais = None
    if request.method == "POST" and not usuario_eh_superusuario():
        filiais = {int(f) for f in usuario_filiais_ativas(session["id_usuario"], cod_empresa)}

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        if request.method == "GET":
            return _html_conferencia(conferir_dias(cur, cod_empresa, [dia])[dia], dia)
        feito = gravar_dia(cur, cod_empresa, dia, str(dados.get("assinatura") or ""), session["id_usuario"], filiais)
        if feito.get("erro"):
            conn.rollback()
            return _html_conferencia(feito["conferencia"], dia, erro=feito["erro"]), 409
        for id_compra in feito["alteradas"]:
            recalcular_status_compra(cur, cod_empresa, id_compra)
        conn.commit()
        aviso = f"Gravado em Compras de Operações: {feito['incluidas']} incluída(s), {len(feito['alteradas'])} alterada(s)."
        return _html_conferencia(conferir_dias(cur, cod_empresa, [dia])[dia], dia, aviso=aviso)
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


@operacoes_bp.route("/compras-logistica/resumo")
@permissao_obrigatoria("OPERACOES", OPCAO, redirecionar_para="operacoes.menu_operacoes")
def compras_logistica_resumo():
    """A folha que Compras fazia à mão: carregamento a carregamento, cada filial
    com o total a pagar do pedido dela, e o motorista embaixo. Só leitura."""
    de, ate = _periodo_da_url()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT c.id_carregamento, c.numero, c.data_pedido, c.situacao,
                   m.nome AS motorista, i.cod_filial, f.nome_filial,
                   SUM(i.quantidade * i.preco_unitario) AS valor,
                   BOOL_OR(i.quantidade IS NULL OR i.preco_unitario IS NULL) AS incompleto
            FROM logistica_carregamentos c
            JOIN logistica_carregamentos_itens i ON i.id_carregamento = c.id_carregamento
            LEFT JOIN filiais f ON f.cod_empresa = i.cod_empresa AND f.cod_filial = i.cod_filial
            LEFT JOIN logistica_motoristas m ON m.id_motorista = c.id_motorista
            WHERE c.cod_empresa = %s AND c.data_pedido BETWEEN %s AND %s
            GROUP BY c.id_carregamento, m.nome, i.cod_filial, f.nome_filial
            ORDER BY c.data_pedido, c.numero, MIN(i.ordem)
        """, (_empresa(), de, ate))
        linhas = cur.fetchall()
    finally:
        cur.close()
        conn.close()

    blocos = {}
    for r in linhas:
        b = blocos.setdefault(r["id_carregamento"], {**r, "filiais": [], "total": 0})
        b["filiais"].append(r)
        b["total"] += r["valor"] or 0
    return render_template(
        "compras_logistica/resumo_compras.html",
        nome_empresa=session.get("nome_empresa", ""),
        blocos=list(blocos.values()),
        total_geral=sum(b["total"] for b in blocos.values()),
        de=de,
        ate=ate,
        um_dia=timedelta(days=1),
        url_voltar=url_for("operacoes.menu_compras_logistica"),
    )


@operacoes_bp.route("/compras-logistica/carregamentos/<int:id_carregamento>/ciente", methods=["POST"])
@permissao_obrigatoria("OPERACOES", OPCAO, redirecionar_para="operacoes.menu_operacoes")
def compras_logistica_ciente(id_carregamento):
    """O usuário dá ciência das alterações do pedido: a bola volta a verde, só para ele."""
    corpo = request.get_json(silent=True) or {}
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        ok = dar_ciencia(cur, _empresa(), session["id_usuario"], id_carregamento, corpo.get("ate"))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    return ({"ok": True}, 200) if ok else ({"ok": False}, 400)


@operacoes_bp.route("/compras-logistica/carregamentos/<int:id_carregamento>")
@permissao_obrigatoria("OPERACOES", OPCAO, redirecionar_para="operacoes.menu_operacoes")
def compras_logistica_carregamento(id_carregamento):
    """O carregamento inteiro, só leitura, com o estágio, os QR Codes e os comprovantes."""
    cod_empresa = _empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT * FROM logistica_carregamentos
            WHERE id_carregamento = %s AND cod_empresa = %s
        """, (id_carregamento, cod_empresa))
        cabecalho = cur.fetchone()
        if not cabecalho:
            flash("Carregamento não encontrado.", "error")
            return redirect(url_for("operacoes.compras_logistica_acompanhar"))
        itens = _itens_do_carregamento(cur, id_carregamento)
        if cabecalho.get("fechado_em"):
            cabecalho["fechado_em_br"] = _utc_para_br(cabecalho["fechado_em"]).strftime("%d/%m/%Y às %H:%M")

        data_pedido = cabecalho["data_pedido"]

        # Cadastro inativo some das opções, mas continua aparecendo no
        # carregamento antigo que o usou.
        usados = cabecalho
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
        historico = _historico_estagios(cur, id_carregamento)
        alteracoes_pedido = alteracoes(
            cur, [id_carregamento], ler_vistos(cur, session["id_usuario"], [id_carregamento]))[id_carregamento]
        qrcodes = _qrcodes_por_filial(cur, id_carregamento)
        comprovantes = _comprovantes_por_filial(cur, id_carregamento)
        comprovantes_gerais = _comprovantes_gerais(cur, id_carregamento)

    finally:
        cur.close()
        conn.close()

    return render_template(
        "compras_logistica/carregamento.html",
        nome_empresa=session.get("nome_empresa", ""),
        cab=cabecalho,
        fechado=cabecalho["situacao"] == "FECHADO",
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
        estagios=ESTAGIOS_CARREGAMENTO,
        tipos_frete=TIPOS_FRETE,
        historico_estagios=historico,
        alteracoes_pedido=alteracoes_pedido,
        qrcodes=qrcodes,
        comprovantes=comprovantes,
        comprovantes_gerais=comprovantes_gerais,
        pago_forcado=bool(cabecalho["pago_forcado"]),
        url_voltar=url_for("operacoes.compras_logistica_acompanhar"),
    )
