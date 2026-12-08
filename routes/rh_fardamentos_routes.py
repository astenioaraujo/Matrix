"""RH → Fardamentos (01/12/2026).

O gerente do posto pede fardamento para os funcionários (um pedido por
posto e data, uma linha por funcionário), o RH marca as linhas enviadas e a
Sugestão de Compra soma o que falta enviar por peça, gênero e tamanho.

As rotas ficam no blueprint de RH (prefixo /rh); este arquivo é importado
no fim de rh_routes.py.
"""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from flask import render_template, session, redirect, url_for, request, flash
from psycopg2.extras import RealDictCursor

from db import get_connection
from security_helpers import permissao_obrigatoria, usuario_tem_permissao
from routes.rh_routes import rh_bp, _filiais_do_usuario

FUSO = ZoneInfo("America/Recife")

# Até quantos dias para trás a data do pedido pode ir (futuro nunca).
DIAS_RETROATIVOS_PEDIDO = 7

# A ordem das listas é a ordem das linhas na Sugestão de Compra. Tamanho
# fora da lista é recusado: texto livre partiria a soma ("G" x "g " x "G.").
TAMANHOS_CAMISA = ["PP", "P", "M", "G", "GG", "XG", "XGG"]
TAMANHOS_CALCA = ["PP", "P", "M", "G", "GG", "XG", "XGG"]  # sem numeração (decisão do cliente, 06/12/2026)
TAMANHOS_BOTA = [str(n) for n in range(33, 47)]

GENEROS = {"M": "Masculino", "F": "Feminino"}

# (chave da quantidade, chave do tamanho, rótulo, lista de tamanhos)
PECAS = [
    ("qtd_camisas", "tamanho_camisa", "Camisas", TAMANHOS_CAMISA),
    ("qtd_calcas", "tamanho_calca", "Calças", TAMANHOS_CALCA),
    ("qtd_botas", "tamanho_bota", "Botas", TAMANHOS_BOTA),
]

# A ponta do pedido é um posto (filiais) OU uma unidade administrativa
# (ADMINISTRATIVO, MOTORISTAS — unidades_administrativas, fora de `filiais`
# para nenhum controle de posto as enxergar). Na tela e na URL a ponta é a
# chave 'F<cod_filial>' ou 'U<id_unidade_administrativa>'.
SQL_CHAVE_PONTA = ("CASE WHEN p.id_unidade_administrativa IS NOT NULL "
                   "THEN 'U' || p.id_unidade_administrativa ELSE 'F' || p.cod_filial END")
SQL_JOIN_PONTA = """
          LEFT JOIN filiais f ON f.cod_empresa = p.cod_empresa AND f.cod_filial = p.cod_filial
          LEFT JOIN unidades_administrativas u
                 ON u.id_unidade_administrativa = p.id_unidade_administrativa"""
SQL_CAMPOS_PONTA = f"""
          {SQL_CHAVE_PONTA} AS chave_ponta,
          CASE WHEN u.id_unidade_administrativa IS NOT NULL THEN u.nome
               ELSE f.cod_filial || ' - ' || f.nome_filial END AS rotulo_ponta,
          CASE WHEN u.id_unidade_administrativa IS NOT NULL THEN u.ordem - 100000
               ELSE f.cod_filial END AS ordem_ponta"""

# Quem vê as unidades administrativas: só quem está autorizado naquela
# unidade (fardamentos_unidades_autorizados, Fardamentos → Configurações) —
# inclusive o superusuário. É um acesso a mais: os postos continuam vindo
# de usuarios_filiais.

# Cada linha passa por: pedido → comprado → enviado (só se envia o comprado).
SITUACOES = {
    "A_COMPRAR": "A comprar",
    "COMPRADO": "Comprados, a enviar",
    "ENVIADO": "Enviados",
    "TODOS": "Todos",
}

FILTRO_SITUACAO = {
    "A_COMPRAR": "AND NOT i.comprado",
    "COMPRADO": "AND i.comprado AND NOT i.enviado",
    "ENVIADO": "AND i.enviado",
}

# As duas marcações têm a mesma tela; o que muda está aqui.
ETAPAS = {
    "compra": {
        "permissao": "COMPRA_FARDAMENTOS",
        "coluna": "comprado",
        "titulo": "Marcar Fardamentos Comprados",
        "rotulo_quem": "Quem comprou",
        "rotulo_data": "Data da compra",
        "verbo": "comprada(s)",
        "situacao_padrao": "A_COMPRAR",
        # pode marcar / pode desfazer (SQL sobre i.)
        "marcavel": "NOT i.comprado",
        "desfazivel": "i.comprado AND NOT i.enviado",
        "msg_desfazer": "Compra desfeita: a linha voltou a \"a comprar\".",
        "msg_nao_desfaz": "Linha não encontrada, não comprada ou já enviada (desfaça o envio antes).",
    },
    "envio": {
        "permissao": "ENVIAR_FARDAMENTOS",
        "coluna": "enviado",
        "titulo": "Marcar Fardamentos Enviados",
        "rotulo_quem": "Quem enviou",
        "rotulo_data": "Data do envio",
        "verbo": "enviada(s)",
        "situacao_padrao": "COMPRADO",
        "marcavel": "i.comprado AND NOT i.enviado",
        "desfazivel": "i.enviado",
        "msg_desfazer": "Envio desfeito: a linha voltou a \"comprado, a enviar\".",
        "msg_nao_desfaz": "Linha não encontrada ou não enviada.",
    },
}


# ------------------------------------------------------------------
# Auxiliares
# ------------------------------------------------------------------
def _hoje_br():
    # o servidor roda em UTC: date.today() viraria o dia às 21h daqui
    return datetime.now(FUSO).date()


def _agora_br():
    return datetime.now(FUSO).replace(tzinfo=None)


def _cod_empresa():
    return str(session["cod_empresa"]).strip()


def _pode(opcao):
    if session.get("tipo_global") == "superusuario":
        return True
    return usuario_tem_permissao(session["id_usuario"], _cod_empresa(), "RH", opcao)


def _filiais(cur):
    """Pontas que o usuário enxerga, unidades administrativas primeiro:
    [{chave, cod_filial, id_unidade_administrativa, nome_filial, rotulo, unidade}]."""
    pontas = []
    cur.execute("""
        SELECT u.id_unidade_administrativa, u.nome
          FROM unidades_administrativas u
          JOIN fardamentos_unidades_autorizados a
            ON a.id_unidade_administrativa = u.id_unidade_administrativa AND a.id_usuario = %s
         WHERE u.cod_empresa = %s AND u.ativo
         ORDER BY u.ordem, u.nome
    """, (session["id_usuario"], _cod_empresa()))
    for u in cur.fetchall():
        pontas.append({
            "chave": f"U{u['id_unidade_administrativa']}", "cod_filial": None,
            "id_unidade_administrativa": u["id_unidade_administrativa"],
            "nome_filial": u["nome"], "rotulo": u["nome"], "unidade": True,
        })
    for f in _filiais_do_usuario(cur, session["id_usuario"], _cod_empresa()):
        pontas.append({
            "chave": f"F{f['cod_filial']}", "cod_filial": f["cod_filial"],
            "id_unidade_administrativa": None, "nome_filial": f["nome_filial"],
            "rotulo": f"{f['cod_filial']} - {f['nome_filial']}", "unidade": False,
        })
    return pontas


def _parse_data(texto, padrao=None):
    try:
        return datetime.strptime((texto or "").strip(), "%Y-%m-%d").date()
    except ValueError:
        return padrao


def _inteiro(texto):
    """Quantidade digitada: vazio = 0; texto que não é inteiro >= 0 = None."""
    texto = (texto or "").strip()
    if not texto:
        return 0
    if not texto.isdigit():
        return None
    return int(texto)


def _periodo_padrao():
    hoje = _hoje_br()
    return date(hoje.year, 1, 1), hoje


def _filtro_filial(filiais, valor):
    """Ponta escolhida no filtro ('F4', 'U1'), só se o usuário a enxerga;
    None = todas as dele. Número puro (link antigo) é posto."""
    valor = (valor or "").strip().upper()
    if valor.isdigit():
        valor = "F" + valor
    return next((f for f in filiais if f["chave"] == valor), None)


def _tipos(cur, so_ativos=True):
    """Tipos de fardamento da empresa (Gerente, Frentista...). id_unidade_administrativa
    nulo = vale para os postos; preenchido = só para aquela unidade."""
    cur.execute(f"""
        SELECT id_tipo_fardamento, nome, id_unidade_administrativa, ativo, ordem
          FROM fardamentos_tipos
         WHERE cod_empresa = %s {'AND ativo' if so_ativos else ''}
         ORDER BY ordem, nome
    """, (_cod_empresa(),))
    return cur.fetchall()


def _tipos_da_ponta(tipos, ponta):
    """Unidade aceita só o tipo dela; posto aceita os tipos sem unidade."""
    return [t for t in tipos
            if t["ativo"] and t["id_unidade_administrativa"] == ponta["id_unidade_administrativa"]]


def _detalhes(cur):
    """Detalhes ativos da farda (hoje só Faixa refletiva). Linha sem = nulo."""
    cur.execute("""
        SELECT id_detalhe, nome FROM fardamentos_detalhes
         WHERE cod_empresa = %s AND ativo ORDER BY ordem, nome
    """, (_cod_empresa(),))
    return cur.fetchall()


def _filtro_tipo(tipos, valor):
    try:
        cod = int(valor)
    except (TypeError, ValueError):
        return None
    return cod if any(t["id_tipo_fardamento"] == cod for t in tipos) else None


def _bloqueio(cur):
    """Linha de fardamentos_parametros se os pedidos estão bloqueados, senão None."""
    cur.execute("""
        SELECT pedidos_bloqueados, alterado_em, alterado_por FROM fardamentos_parametros
         WHERE cod_empresa = %s AND pedidos_bloqueados
    """, (_cod_empresa(),))
    return cur.fetchone()


MSG_PEDIDO_VAZIO = "Inclua pelo menos um funcionário no pedido."
MSG_BLOQUEIO = "Os pedidos de fardamento estão bloqueados: não entra pedido novo nem se altera pedido."


def _descricao_peca(qtd, tamanho):
    return f"{qtd} × {tamanho}" if qtd else ""


# ------------------------------------------------------------------
# Menu
# ------------------------------------------------------------------
@rh_bp.route("/fardamentos/menu")
def fardamentos_menu():
    if "id_usuario" not in session or "cod_empresa" not in session:
        return redirect(url_for("auth.index"))

    pode = {
        "pode_solicitar": _pode("SOLICITAR_FARDAMENTOS"),
        "pode_consultar": _pode("CONSULTAR_FARDAMENTOS"),
        "pode_enviar": _pode("ENVIAR_FARDAMENTOS"),
        "pode_compra": _pode("COMPRA_FARDAMENTOS"),
        "pode_configurar": _pode("CONFIGURAR_FARDAMENTOS"),
    }
    if not any(pode.values()) and not _pode("MENU_FARDAMENTOS"):
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("rh.menu_rh"))

    return render_template(
        "fardamentos/menu.html",
        cod_empresa=_cod_empresa(),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("rh.menu_rh"),
        texto_voltar="← Voltar",
        **pode
    )


# ------------------------------------------------------------------
# Solicitar: lista de pedidos do posto no ano
# ------------------------------------------------------------------
@rh_bp.route("/fardamentos/solicitar")
@permissao_obrigatoria("RH", "SOLICITAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_solicitar():
    cod_empresa = _cod_empresa()
    try:
        ano = int(request.args.get("ano") or _hoje_br().year)
    except ValueError:
        ano = _hoje_br().year

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais = _filiais(cur)
        if not filiais:
            flash("Seu usuário não está ligado a nenhum posto.", "error")
            return redirect(url_for("rh.fardamentos_menu"))

        ponta = _filtro_filial(filiais, request.args.get("filial")) or filiais[0]
        bloqueio = _bloqueio(cur)

        cur.execute(f"""
            SELECT p.id_pedido, p.data_pedido, p.nome_solicitante, p.criado_em,
                   COUNT(i.id_item)                         AS funcionarios,
                   COALESCE(SUM(i.qtd_calcas), 0)           AS calcas,
                   COALESCE(SUM(i.qtd_camisas), 0)          AS camisas,
                   COALESCE(SUM(i.qtd_botas), 0)            AS botas,
                   COUNT(i.id_item) FILTER (WHERE i.comprado) AS comprados,
                   COUNT(i.id_item) FILTER (WHERE i.enviado)  AS enviados
              FROM fardamentos_pedidos p
              LEFT JOIN fardamentos_pedidos_itens i ON i.id_pedido = p.id_pedido
             WHERE p.cod_empresa = %s AND {SQL_CHAVE_PONTA} = %s
               AND EXTRACT(YEAR FROM p.data_pedido) = %s
             GROUP BY p.id_pedido
             ORDER BY p.data_pedido DESC, p.id_pedido DESC
        """, (cod_empresa, ponta["chave"], ano))
        pedidos = cur.fetchall()

        ids = [p["id_pedido"] for p in pedidos]
        itens_por_pedido = {}
        if ids:
            cur.execute("""
                SELECT i.*, t.nome AS tipo_nome, d.nome AS detalhe_nome
                  FROM fardamentos_pedidos_itens i
                  LEFT JOIN fardamentos_tipos t ON t.id_tipo_fardamento = i.id_tipo_fardamento
                  LEFT JOIN fardamentos_detalhes d ON d.id_detalhe = i.id_detalhe
                 WHERE i.id_pedido = ANY(%s)
                 ORDER BY i.ordem, i.id_item
            """, (ids,))
            for item in cur.fetchall():
                itens_por_pedido.setdefault(item["id_pedido"], []).append(item)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "fardamentos/solicitar.html",
        bloqueio=bloqueio,
        nome_empresa=session.get("nome_empresa", ""),
        filiais=filiais,
        ponta=ponta["chave"],
        ano=ano,
        pedidos=pedidos,
        itens_por_pedido=itens_por_pedido,
        generos=GENEROS,
        url_voltar=url_for("rh.fardamentos_menu"),
        texto_voltar="← Voltar",
    )


# ------------------------------------------------------------------
# Pedido: novo / editar / excluir
# ------------------------------------------------------------------
def _funcionarios_do_posto(cur, cod_empresa, cod_filial):
    if cod_filial is None:  # unidade administrativa não tem cadastro de funcionários
        return []
    cur.execute("""
        SELECT id, nome
          FROM funcionarios
         WHERE cod_empresa = %s AND cod_filial = %s
           AND ativo AND data_demissao IS NULL
         ORDER BY nome
    """, (cod_empresa, cod_filial))
    return cur.fetchall()


def _linhas_do_form(form, tipos_validos, detalhes_validos=()):
    """Lê as linhas do formulário. Devolve (linhas, erros). tipos_validos são
    os tipos que a ponta do pedido aceita (_tipos_da_ponta)."""
    ids_tipos = {t["id_tipo_fardamento"] for t in tipos_validos}
    ids_detalhes = {d["id_detalhe"] for d in detalhes_validos}
    campos = ["nome", "tipo", "detalhe", "genero", "qtd_calcas", "tamanho_calca", "qtd_camisas",
              "tamanho_camisa", "qtd_botas", "tamanho_bota"]
    colunas = {c: form.getlist(c + "[]") for c in campos}
    total = max((len(v) for v in colunas.values()), default=0)

    linhas, erros, vistos = [], [], set()
    for i in range(total):
        bruto = {c: (colunas[c][i] if i < len(colunas[c]) else "").strip() for c in campos}
        bruto["nome"] = " ".join(bruto["nome"].upper().split())
        for _, chave_tam, _, _ in PECAS:
            bruto[chave_tam] = bruto[chave_tam].upper()

        vazia = not bruto["nome"] and not any(
            bruto[c] for c in ("qtd_calcas", "qtd_camisas", "qtd_botas")
        )
        if vazia:
            continue

        linha = dict(bruto)
        rotulo = bruto["nome"] or f"linha {i + 1}"
        if not bruto["nome"]:
            erros.append(f"{rotulo}: informe o nome do funcionário.")
        elif bruto["nome"] in vistos:
            erros.append(f"{rotulo}: funcionário repetido no mesmo pedido.")
        vistos.add(bruto["nome"])

        try:
            tipo = int(bruto["tipo"])
        except ValueError:
            tipo = None
        if tipo is None and len(ids_tipos) == 1:
            tipo = next(iter(ids_tipos))  # unidade: só existe um tipo possível
        if tipo not in ids_tipos:
            erros.append(f"{rotulo}: escolha o tipo de fardamento.")
            tipo = None
        linha["id_tipo_fardamento"] = tipo

        if bruto["detalhe"]:
            try:
                detalhe = int(bruto["detalhe"])
            except ValueError:
                detalhe = None
            if detalhe not in ids_detalhes:
                erros.append(f"{rotulo}: detalhe inválido.")
                detalhe = None
        else:
            detalhe = None
        linha["id_detalhe"] = detalhe

        if bruto["genero"] not in GENEROS:
            erros.append(f"{rotulo}: escolha masculino ou feminino.")

        algum = False
        for chave_qtd, chave_tam, nome_peca, tamanhos in PECAS:
            qtd = _inteiro(bruto[chave_qtd])
            if qtd is None:
                erros.append(f"{rotulo}: quantidade de {nome_peca.lower()} inválida.")
                qtd = 0
            linha[chave_qtd] = qtd
            if qtd:
                algum = True
                if bruto[chave_tam] not in tamanhos:
                    erros.append(f"{rotulo}: escolha o tamanho de {nome_peca.lower()}.")
            else:
                linha[chave_tam] = ""
        if not algum and bruto["nome"]:
            erros.append(f"{rotulo}: informe a quantidade de pelo menos uma peça.")

        linhas.append(linha)

    if not linhas and not erros:
        erros.append(MSG_PEDIDO_VAZIO)
    return linhas, erros


def _tela_pedido(cur, ponta, pedido, linhas, data_pedido, erros=None):
    hoje = _hoje_br()
    tipos = _tipos_da_ponta(_tipos(cur), ponta)
    return render_template(
        "fardamentos/pedido.html",
        nome_empresa=session.get("nome_empresa", ""),
        ponta=ponta["chave"],
        rotulo_ponta=ponta["rotulo"],
        pedido=pedido,
        linhas=linhas,
        data_pedido=data_pedido,
        data_min=hoje - timedelta(days=DIAS_RETROATIVOS_PEDIDO),
        data_max=hoje,
        funcionarios=_funcionarios_do_posto(cur, _cod_empresa(), ponta["cod_filial"]),
        erros=erros or [],
        generos=GENEROS,
        tipos=[{"id": t["id_tipo_fardamento"], "nome": t["nome"]} for t in tipos],
        detalhes=[{"id": d["id_detalhe"], "nome": d["nome"]} for d in _detalhes(cur)],
        tamanhos_camisa=TAMANHOS_CAMISA,
        tamanhos_calca=TAMANHOS_CALCA,
        tamanhos_bota=TAMANHOS_BOTA,
        url_voltar=url_for("rh.fardamentos_solicitar", filial=ponta["chave"],
                           ano=(data_pedido or hoje).year),
        texto_voltar="← Voltar",
    )


def _carregar_pedido(cur, id_pedido, filiais):
    cur.execute(f"""
        SELECT p.*, {SQL_CHAVE_PONTA} AS chave_ponta
          FROM fardamentos_pedidos p
         WHERE p.id_pedido = %s AND p.cod_empresa = %s
    """, (id_pedido, _cod_empresa()))
    pedido = cur.fetchone()
    ponta = _filtro_filial(filiais, pedido["chave_ponta"]) if pedido else None
    if not ponta:
        return None
    pedido["ponta"] = ponta
    cur.execute("""
        SELECT * FROM fardamentos_pedidos_itens
         WHERE id_pedido = %s ORDER BY ordem, id_item
    """, (id_pedido,))
    pedido["itens"] = cur.fetchall()
    # comprado já trava: o RH comprou pelo que estava pedido
    pedido["algum_comprado"] = any(i["comprado"] for i in pedido["itens"])
    return pedido


@rh_bp.route("/fardamentos/pedido/novo", methods=["GET", "POST"])
@rh_bp.route("/fardamentos/pedido/<int:id_pedido>/editar", methods=["GET", "POST"])
@permissao_obrigatoria("RH", "SOLICITAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_pedido(id_pedido=None):
    cod_empresa = _cod_empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais = _filiais(cur)
        pedido = None

        if _bloqueio(cur):
            flash(MSG_BLOQUEIO, "error")
            return redirect(url_for("rh.fardamentos_solicitar", filial=request.values.get("filial") or ""))

        if id_pedido:
            pedido = _carregar_pedido(cur, id_pedido, filiais)
            if not pedido:
                flash("Pedido não encontrado.", "error")
                return redirect(url_for("rh.fardamentos_solicitar"))
            if pedido["algum_comprado"]:
                flash("Este pedido já tem fardamento comprado e não pode mais ser alterado.", "error")
                return redirect(url_for("rh.fardamentos_solicitar", filial=pedido["chave_ponta"],
                                        ano=pedido["data_pedido"].year))
            ponta = pedido["ponta"]
        else:
            ponta = _filtro_filial(filiais, request.values.get("filial"))
            if ponta is None:
                flash("Escolha um posto seu para fazer o pedido.", "error")
                return redirect(url_for("rh.fardamentos_solicitar"))
        cod_filial = ponta["cod_filial"]

        if request.method == "GET":
            if pedido:
                linhas = pedido["itens"]
                data_pedido = pedido["data_pedido"]
            else:
                linhas, data_pedido = [], _hoje_br()
            return _tela_pedido(cur, ponta, pedido, linhas, data_pedido)

        # ---------------- POST ----------------
        linhas, erros = _linhas_do_form(request.form, _tipos_da_ponta(_tipos(cur), ponta),
                                        _detalhes(cur))
        # Editar e tirar todos os funcionários = excluir o pedido (não há
        # mais botão Excluir em Solicitar).
        if pedido and not linhas and erros == [MSG_PEDIDO_VAZIO]:
            destino = url_for("rh.fardamentos_solicitar", filial=ponta["chave"],
                              ano=pedido["data_pedido"].year)
            cur.execute("SELECT id_pedido FROM fardamentos_pedidos WHERE id_pedido = %s FOR UPDATE",
                        (pedido["id_pedido"],))
            cur.execute("SELECT 1 FROM fardamentos_pedidos_itens WHERE id_pedido = %s AND comprado LIMIT 1",
                        (pedido["id_pedido"],))
            if cur.fetchone():
                conn.rollback()
                flash("Este pedido já tem fardamento comprado e não pode ser excluído.", "error")
                return redirect(destino)
            cur.execute("DELETE FROM fardamentos_pedidos WHERE id_pedido = %s", (pedido["id_pedido"],))
            conn.commit()
            flash(f"Pedido de {pedido['data_pedido']:%d/%m/%Y} excluído: ficou sem nenhum funcionário.",
                  "success")
            return redirect(destino)

        data_pedido = _parse_data(request.form.get("data_pedido"))
        hoje = _hoje_br()
        if not data_pedido:
            erros.insert(0, "Informe a data do pedido.")
        elif pedido and data_pedido == pedido["data_pedido"]:
            pass  # editar sem mudar a data não esbarra na janela de 7 dias
        elif data_pedido > hoje:
            erros.insert(0, "A data do pedido não pode ser futura.")
        elif data_pedido < hoje - timedelta(days=DIAS_RETROATIVOS_PEDIDO):
            erros.insert(0, f"A data do pedido não pode ser anterior a "
                            f"{(hoje - timedelta(days=DIAS_RETROATIVOS_PEDIDO)):%d/%m/%Y}.")

        if erros:
            return _tela_pedido(cur, ponta, pedido, linhas, data_pedido or hoje, erros)

        # funcionário do cadastro, casado pelo nome dentro do posto
        ids_func = {f["nome"].strip().upper(): f["id"]
                    for f in _funcionarios_do_posto(cur, cod_empresa, cod_filial)}

        if pedido:
            # trava o pedido e confere de novo: o RH pode ter marcado a
            # compra enquanto o gerente editava
            cur.execute("SELECT id_pedido FROM fardamentos_pedidos WHERE id_pedido = %s FOR UPDATE",
                        (pedido["id_pedido"],))
            cur.execute("SELECT 1 FROM fardamentos_pedidos_itens WHERE id_pedido = %s AND comprado LIMIT 1",
                        (pedido["id_pedido"],))
            if cur.fetchone():
                conn.rollback()
                flash("Este pedido já tem fardamento comprado e não pode mais ser alterado.", "error")
                return redirect(url_for("rh.fardamentos_solicitar", filial=ponta["chave"],
                                        ano=data_pedido.year))
            id_final = pedido["id_pedido"]
            cur.execute("""
                UPDATE fardamentos_pedidos
                   SET data_pedido = %s, atualizado_em = now()
                 WHERE id_pedido = %s
            """, (data_pedido, id_final))
            cur.execute("DELETE FROM fardamentos_pedidos_itens WHERE id_pedido = %s", (id_final,))
        else:
            cur.execute("""
                INSERT INTO fardamentos_pedidos
                       (cod_empresa, cod_filial, id_unidade_administrativa, data_pedido,
                        id_usuario_solicitante, nome_solicitante)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING id_pedido
            """, (cod_empresa, cod_filial, ponta["id_unidade_administrativa"], data_pedido,
                  session["id_usuario"], session.get("nome_usuario")))
            id_final = cur.fetchone()["id_pedido"]

        for ordem, l in enumerate(linhas, start=1):
            cur.execute("""
                INSERT INTO fardamentos_pedidos_itens
                       (cod_empresa, id_pedido, id_funcionario, nome_funcionario, genero,
                        qtd_calcas, tamanho_calca, qtd_camisas, tamanho_camisa,
                        qtd_botas, tamanho_bota, ordem, id_tipo_fardamento, id_detalhe)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (cod_empresa, id_final, ids_func.get(l["nome"]), l["nome"], l["genero"],
                  l["qtd_calcas"], l["tamanho_calca"] or None,
                  l["qtd_camisas"], l["tamanho_camisa"] or None,
                  l["qtd_botas"], l["tamanho_bota"] or None, ordem, l["id_tipo_fardamento"],
                  l["id_detalhe"]))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    flash("Pedido de fardamento gravado.", "success")
    return redirect(url_for("rh.fardamentos_solicitar", filial=ponta["chave"], ano=data_pedido.year))


@rh_bp.route("/fardamentos/pedido/<int:id_pedido>/excluir", methods=["POST"])
@permissao_obrigatoria("RH", "SOLICITAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_pedido_excluir(id_pedido):
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        pedido = _carregar_pedido(cur, id_pedido, _filiais(cur))
        if not pedido:
            flash("Pedido não encontrado.", "error")
            return redirect(url_for("rh.fardamentos_solicitar"))
        destino = url_for("rh.fardamentos_solicitar", filial=pedido["chave_ponta"],
                          ano=pedido["data_pedido"].year)
        if _bloqueio(cur):
            flash(MSG_BLOQUEIO, "error")
            return redirect(destino)
        cur.execute("SELECT id_pedido FROM fardamentos_pedidos WHERE id_pedido = %s FOR UPDATE",
                    (id_pedido,))
        cur.execute("SELECT 1 FROM fardamentos_pedidos_itens WHERE id_pedido = %s AND comprado LIMIT 1",
                    (id_pedido,))
        if cur.fetchone():
            conn.rollback()
            flash("Este pedido já tem fardamento comprado e não pode ser excluído.", "error")
            return redirect(destino)
        cur.execute("DELETE FROM fardamentos_pedidos WHERE id_pedido = %s", (id_pedido,))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    flash("Pedido excluído.", "success")
    return redirect(destino)


# ------------------------------------------------------------------
# Consulta das linhas (Consultar, Marcar Enviados e Compra leem daqui)
# ------------------------------------------------------------------
def _filtros_periodo():
    ini_padrao, fim_padrao = _periodo_padrao()
    data_ini = _parse_data(request.args.get("data_ini"), ini_padrao)
    data_fim = _parse_data(request.args.get("data_fim"), fim_padrao)
    if data_fim < data_ini:
        data_ini, data_fim = data_fim, data_ini
    return data_ini, data_fim


def _itens(cur, filiais, data_ini, data_fim, ponta=None, situacao="TODOS", tipo=None):
    chaves = [ponta["chave"]] if ponta else [f["chave"] for f in filiais]
    if not chaves:
        return []
    filtro_situacao = FILTRO_SITUACAO.get(situacao, "")
    filtro_tipo = "AND i.id_tipo_fardamento = %s" if tipo else ""
    params = [_cod_empresa(), chaves, data_ini, data_fim] + ([tipo] if tipo else [])
    cur.execute(f"""
        SELECT i.*, p.data_pedido, p.nome_solicitante, {SQL_CAMPOS_PONTA},
               t.nome AS tipo_nome, t.ordem AS tipo_ordem,
               d.nome AS detalhe_nome, d.ordem AS detalhe_ordem
          FROM fardamentos_pedidos_itens i
          JOIN fardamentos_pedidos p ON p.id_pedido = i.id_pedido
          {SQL_JOIN_PONTA}
          LEFT JOIN fardamentos_tipos t ON t.id_tipo_fardamento = i.id_tipo_fardamento
          LEFT JOIN fardamentos_detalhes d ON d.id_detalhe = i.id_detalhe
         WHERE p.cod_empresa = %s
           AND {SQL_CHAVE_PONTA} = ANY(%s)
           AND p.data_pedido BETWEEN %s AND %s
           {filtro_situacao}
           {filtro_tipo}
         ORDER BY p.data_pedido, ordem_ponta, p.id_pedido, i.ordem, i.id_item
    """, params)
    return cur.fetchall()


def _totais(itens):
    return {
        "funcionarios": len(itens),
        "calcas": sum(i["qtd_calcas"] for i in itens),
        "camisas": sum(i["qtd_camisas"] for i in itens),
        "botas": sum(i["qtd_botas"] for i in itens),
    }


def _contexto_filtros(cur, filiais):
    data_ini, data_fim = _filtros_periodo()
    ponta = _filtro_filial(filiais, request.args.get("filial"))
    situacao = request.args.get("situacao", "").upper()
    tipos = _tipos(cur, so_ativos=False)
    tipo = _filtro_tipo(tipos, request.args.get("tipo"))
    return data_ini, data_fim, ponta, situacao, tipos, tipo


@rh_bp.route("/fardamentos/consultar")
@permissao_obrigatoria("RH", "CONSULTAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_consultar():
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais = _filiais(cur)
        data_ini, data_fim, ponta, situacao, tipos, tipo = _contexto_filtros(cur, filiais)
        if situacao not in SITUACOES:
            situacao = "TODOS"
        itens = _itens(cur, filiais, data_ini, data_fim, ponta, situacao, tipo)
    finally:
        cur.close()
        conn.close()

    return render_template(
        "fardamentos/consultar.html",
        nome_empresa=session.get("nome_empresa", ""),
        filiais=filiais, ponta=ponta["chave"] if ponta else "",
        tipos=tipos, tipo_sel=tipo or "",
        data_ini=data_ini, data_fim=data_fim,
        situacao=situacao, situacoes=SITUACOES,
        itens=itens, totais=_totais(itens), generos=GENEROS,
        url_voltar=url_for("rh.fardamentos_menu"), texto_voltar="← Voltar",
    )


# ------------------------------------------------------------------
# Marcar comprados / enviados (mesma tela, etapa diferente)
# ------------------------------------------------------------------
def _tela_etapa(etapa):
    cfg = ETAPAS[etapa]
    if not _pode(cfg["permissao"]):
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("rh.fardamentos_menu"))

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais = _filiais(cur)
        data_ini, data_fim, ponta, situacao, tipos, tipo = _contexto_filtros(cur, filiais)
        if situacao not in SITUACOES:
            situacao = cfg["situacao_padrao"]
        itens = _itens(cur, filiais, data_ini, data_fim, ponta, situacao, tipo)
    finally:
        cur.close()
        conn.close()

    for i in itens:
        if etapa == "compra":
            i["marcavel"] = not i["comprado"]
            i["desfazivel"] = i["comprado"] and not i["enviado"]
        else:
            i["marcavel"] = i["comprado"] and not i["enviado"]
            i["desfazivel"] = i["enviado"]

    agora = _agora_br()
    return render_template(
        "fardamentos/etapa.html",
        etapa=etapa, cfg=cfg,
        nome_empresa=session.get("nome_empresa", ""),
        filiais=filiais, ponta=ponta["chave"] if ponta else "",
        tipos=tipos, tipo_sel=tipo or "",
        data_ini=data_ini, data_fim=data_fim,
        situacao=situacao, situacoes=SITUACOES,
        itens=itens, totais=_totais(itens), generos=GENEROS,
        data_marca=agora.date(), hora_marca=agora.strftime("%H:%M"),
        quem=session.get("nome_usuario") or "",
        url_voltar=url_for("rh.fardamentos_menu"), texto_voltar="← Voltar",
    )


@rh_bp.route("/fardamentos/compras")
def fardamentos_compras():
    return _tela_etapa("compra")


@rh_bp.route("/fardamentos/envios")
def fardamentos_envios():
    return _tela_etapa("envio")


def _ids_permitidos(cur, ids, filiais):
    """Dos ids recebidos, os que são da empresa e de um posto do usuário."""
    if not ids:
        return []
    cur.execute(f"""
        SELECT i.id_item
          FROM fardamentos_pedidos_itens i
          JOIN fardamentos_pedidos p ON p.id_pedido = i.id_pedido
         WHERE i.id_item = ANY(%s) AND p.cod_empresa = %s AND {SQL_CHAVE_PONTA} = ANY(%s)
    """, (ids, _cod_empresa(), [f["chave"] for f in filiais]))
    return [r["id_item"] for r in cur.fetchall()]


def _destino_etapa(etapa):
    return url_for("rh.fardamentos_compras" if etapa == "compra" else "rh.fardamentos_envios", **{
        k: request.form.get(k) for k in ("data_ini", "data_fim", "filial", "situacao", "tipo")
        if request.form.get(k)
    })


@rh_bp.route("/fardamentos/<etapa>/marcar", methods=["POST"])
def fardamentos_marcar(etapa):
    if etapa not in ETAPAS:
        return redirect(url_for("rh.fardamentos_menu"))
    cfg = ETAPAS[etapa]
    if not _pode(cfg["permissao"]):
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("rh.fardamentos_menu"))

    destino = _destino_etapa(etapa)
    try:
        ids = [int(x) for x in request.form.getlist("ids")]
    except ValueError:
        ids = []
    data_marca = _parse_data(request.form.get("data_marca"))
    hora = (request.form.get("hora_marca") or "").strip()
    quem = " ".join((request.form.get("quem") or "").split())

    erro = None
    if not ids:
        erro = "Marque pelo menos uma linha."
    elif not data_marca:
        erro = "Informe a data."
    elif data_marca > _hoje_br():
        erro = "A data não pode ser futura."
    elif not quem:
        erro = f"Informe {cfg['rotulo_quem'].lower()}."
    try:
        hora_marca = datetime.strptime(hora, "%H:%M").time()
    except ValueError:
        hora_marca = None
        erro = erro or "Informe a hora."
    if erro:
        flash(erro, "error")
        return redirect(destino)

    col = cfg["coluna"]  # 'comprado' ou 'enviado' — vem do dicionário, nunca do usuário
    usuario_col = "id_usuario_compra" if etapa == "compra" else "id_usuario_envio"
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        ids = _ids_permitidos(cur, ids, _filiais(cur))
        cur.execute(f"""
            UPDATE fardamentos_pedidos_itens i
               SET {col} = TRUE, {col}_em = %s, {col}_por = %s,
                   {usuario_col} = %s, atualizado_em = now()
             WHERE i.id_item = ANY(%s) AND {cfg["marcavel"]}
        """, (datetime.combine(data_marca, hora_marca), quem, session["id_usuario"], ids))
        marcados = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    ignoradas = len(ids) - marcados
    msg = f"{marcados} linha(s) marcada(s) como {cfg['verbo']}."
    if ignoradas:
        msg += f" {ignoradas} ignorada(s): já não estavam nessa etapa."
    flash(msg, "success")
    return redirect(destino)


@rh_bp.route("/fardamentos/<etapa>/<int:id_item>/desfazer", methods=["POST"])
def fardamentos_desfazer(etapa, id_item):
    if etapa not in ETAPAS:
        return redirect(url_for("rh.fardamentos_menu"))
    cfg = ETAPAS[etapa]
    if not _pode(cfg["permissao"]):
        flash("Você não tem permissão para acessar esta opção.", "error")
        return redirect(url_for("rh.fardamentos_menu"))

    col = cfg["coluna"]
    usuario_col = "id_usuario_compra" if etapa == "compra" else "id_usuario_envio"
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        ids = _ids_permitidos(cur, [id_item], _filiais(cur))
        cur.execute(f"""
            UPDATE fardamentos_pedidos_itens i
               SET {col} = FALSE, {col}_em = NULL, {col}_por = NULL,
                   {usuario_col} = NULL, atualizado_em = now()
             WHERE i.id_item = ANY(%s) AND {cfg["desfazivel"]}
        """, (ids,))
        desfeitos = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    if desfeitos:
        flash(cfg["msg_desfazer"], "success")
    else:
        flash(cfg["msg_nao_desfaz"], "error")
    return redirect(_destino_etapa(etapa))


# ------------------------------------------------------------------
# Sugestão de compra
# ------------------------------------------------------------------
def _grade_por_tipo(itens):
    """Um conjunto de quadros por tipo de fardamento: a farda do gerente não é
    a do frentista, então os tamanhos não se somam entre tipos.
    [{tipo, blocos: [...]}]; linha sem tipo vai para "Sem tipo", no fim."""
    grupos = {}
    for i in itens:
        chave = (i["tipo_ordem"] if i["tipo_ordem"] is not None else 10**6,
                 i["tipo_nome"] or "Sem tipo",
                 i["detalhe_ordem"] if i["detalhe_ordem"] is not None else -1,
                 i["detalhe_nome"] or "")
        grupos.setdefault(chave, []).append(i)
    # com faixa refletiva é outra peça: quadro próprio, logo depois do sem
    return [{"tipo": nome, "detalhe": detalhe, "blocos": _grade_por_tamanho(lista)}
            for (_, nome, _, detalhe), lista in sorted(grupos.items())]


def _grade_por_tamanho(itens):
    """[{peca, linhas: [{tamanho, M, F, total}], total: {M, F, total}}]"""
    blocos = []
    for chave_qtd, chave_tam, nome_peca, tamanhos in PECAS:
        somas = {}
        for i in itens:
            if i[chave_qtd]:
                tam = i[chave_tam] or "?"
                somas.setdefault(tam, {"M": 0, "F": 0})
                somas[tam][i["genero"]] += i[chave_qtd]
        ordem = [t for t in tamanhos if t in somas] + sorted(t for t in somas if t not in tamanhos)
        linhas = [{"tamanho": t, "M": somas[t]["M"], "F": somas[t]["F"],
                   "total": somas[t]["M"] + somas[t]["F"]} for t in ordem]
        total = {"M": sum(l["M"] for l in linhas), "F": sum(l["F"] for l in linhas)}
        total["total"] = total["M"] + total["F"]
        blocos.append({"peca": nome_peca, "linhas": linhas, "total": total})
    return blocos


def _grade_por_posto(itens):
    chaves = [(q, g) for q, _, _, _ in PECAS for g in ("M", "F")]
    postos = {}
    for i in itens:
        p = postos.setdefault(i["chave_ponta"], {
            "rotulo_ponta": i["rotulo_ponta"], "ordem_ponta": i["ordem_ponta"],
            "funcionarios": 0, "valores": {c: 0 for c in chaves},
        })
        p["funcionarios"] += 1
        for q, _, _, _ in PECAS:
            p["valores"][(q, i["genero"])] += i[q]
    linhas = sorted(postos.values(), key=lambda p: p["ordem_ponta"])
    for p in linhas:
        p["total"] = sum(p["valores"].values())
    total = {
        "funcionarios": sum(p["funcionarios"] for p in linhas),
        "valores": {c: sum(p["valores"][c] for p in linhas) for c in chaves},
    }
    total["total"] = sum(total["valores"].values())
    return chaves, linhas, total


@rh_bp.route("/fardamentos/compra")
@permissao_obrigatoria("RH", "COMPRA_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_compra():
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        filiais = _filiais(cur)
        data_ini, data_fim, ponta, situacao, tipos, tipo = _contexto_filtros(cur, filiais)
        if situacao not in SITUACOES:
            situacao = "A_COMPRAR"
        itens = _itens(cur, filiais, data_ini, data_fim, ponta, situacao, tipo)
    finally:
        cur.close()
        conn.close()

    chaves, postos, total_postos = _grade_por_posto(itens)
    return render_template(
        "fardamentos/compra.html",
        nome_empresa=session.get("nome_empresa", ""),
        filiais=filiais, ponta=ponta["chave"] if ponta else "",
        tipos=tipos, tipo_sel=tipo or "",
        data_ini=data_ini, data_fim=data_fim,
        situacao=situacao, situacoes=SITUACOES,
        grupos_tipo=_grade_por_tipo(itens),
        chaves=chaves, postos=postos, total_postos=total_postos,
        pecas=[(q, nome) for q, _, nome, _ in PECAS],
        generos=GENEROS,
        url_voltar=url_for("rh.fardamentos_menu"), texto_voltar="← Voltar",
    )


# ------------------------------------------------------------------
# Configurações: quem pode pedir para as unidades administrativas
# ------------------------------------------------------------------
@rh_bp.route("/fardamentos/configuracoes")
@permissao_obrigatoria("RH", "CONFIGURAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_configuracoes():
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT pedidos_bloqueados, alterado_em, alterado_por FROM fardamentos_parametros
             WHERE cod_empresa = %s
        """, (_cod_empresa(),))
        parametros = cur.fetchone() or {"pedidos_bloqueados": False, "alterado_em": None,
                                         "alterado_por": None}
    finally:
        cur.close()
        conn.close()
    return render_template(
        "fardamentos/menu_configuracoes.html",
        parametros=parametros,
        cod_empresa=_cod_empresa(),
        nome_empresa=session.get("nome_empresa", ""),
        url_voltar=url_for("rh.fardamentos_menu"), texto_voltar="← Voltar",
    )


@rh_bp.route("/fardamentos/configuracoes/acessos", methods=["GET", "POST"])
@permissao_obrigatoria("RH", "CONFIGURAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_configuracoes_acessos():
    """Grade usuários da empresa × unidades administrativas. O POST manda o
    estado de todas as caixinhas e a lista da empresa é reescrita."""
    cod_empresa = _cod_empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT id_unidade_administrativa, nome
              FROM unidades_administrativas
             WHERE cod_empresa = %s AND ativo
             ORDER BY ordem, nome
        """, (cod_empresa,))
        unidades = cur.fetchall()

        # superusuário entra mesmo sem vínculo em usuarios_empresas: sem isso
        # ele não aparece na grade e o Salvar apagaria a autorização dele
        cur.execute("""
            SELECT u.id_usuario, u.nome, u.email
              FROM usuarios u
             WHERE u.ativo
               AND (u.tipo_global = 'superusuario'
                    OR EXISTS (SELECT 1 FROM usuarios_empresas ue
                                WHERE ue.id_usuario = u.id_usuario AND ue.cod_empresa = %s
                                  AND COALESCE(ue.ativo, true)))
             ORDER BY u.nome
        """, (cod_empresa,))
        usuarios = cur.fetchall()

        if request.method == "POST":
            ids_unidades = {u["id_unidade_administrativa"] for u in unidades}
            ids_usuarios = {u["id_usuario"] for u in usuarios}
            marcados = set()
            for valor in request.form.getlist("aut"):
                try:
                    id_usuario, id_unidade = (int(x) for x in valor.split("-"))
                except ValueError:
                    continue
                if id_usuario in ids_usuarios and id_unidade in ids_unidades:
                    marcados.add((id_usuario, id_unidade))
            cur.execute("DELETE FROM fardamentos_unidades_autorizados WHERE cod_empresa = %s",
                        (cod_empresa,))
            for id_usuario, id_unidade in sorted(marcados):
                cur.execute("""
                    INSERT INTO fardamentos_unidades_autorizados
                           (cod_empresa, id_unidade_administrativa, id_usuario)
                    VALUES (%s, %s, %s)
                """, (cod_empresa, id_unidade, id_usuario))
            conn.commit()
            flash("Autorizações gravadas.", "success")
            return redirect(url_for("rh.fardamentos_configuracoes_acessos"))

        cur.execute("""
            SELECT id_usuario, id_unidade_administrativa
              FROM fardamentos_unidades_autorizados
             WHERE cod_empresa = %s
        """, (cod_empresa,))
        autorizados = {(r["id_usuario"], r["id_unidade_administrativa"]) for r in cur.fetchall()}
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    # autorizados primeiro
    usuarios.sort(key=lambda u: (not any((u["id_usuario"], x["id_unidade_administrativa"]) in autorizados
                                         for x in unidades), u["nome"] or ""))
    return render_template(
        "fardamentos/configuracoes.html",
        nome_empresa=session.get("nome_empresa", ""),
        unidades=unidades, usuarios=usuarios, autorizados=autorizados,
        url_voltar=url_for("rh.fardamentos_configuracoes"), texto_voltar="← Voltar",
    )


# ------------------------------------------------------------------
# Configurações: tipos de fardamento
# ------------------------------------------------------------------
@rh_bp.route("/fardamentos/configuracoes/tipos", methods=["GET", "POST"])
@permissao_obrigatoria("RH", "CONFIGURAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_configuracoes_tipos():
    """Cadastro dos tipos (Gerente, Frentista...). Tipo não se exclui:
    o que não se usa mais fica inativo (as linhas antigas apontam para ele)."""
    cod_empresa = _cod_empresa()
    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cur.execute("""
            SELECT id_unidade_administrativa, nome FROM unidades_administrativas
             WHERE cod_empresa = %s AND ativo ORDER BY ordem, nome
        """, (cod_empresa,))
        unidades = cur.fetchall()
        ids_unidades = {u["id_unidade_administrativa"] for u in unidades}

        if request.method == "POST":
            def ler(nome, vale, ordem):
                nome = " ".join((nome or "").split())
                vale = (vale or "").strip()
                if vale in ("", "P"):
                    unidade = None
                else:
                    try:
                        unidade = int(vale)
                    except ValueError:
                        unidade = -1
                    if unidade not in ids_unidades:
                        return None, "Escolha onde o tipo vale."
                try:
                    ordem = int(ordem or 10)
                except ValueError:
                    return None, "Ordem inválida."
                if not nome:
                    return None, "Informe o nome do tipo."
                return (nome, unidade, ordem), None

            erros = []
            alteracoes = []
            for id_tipo in request.form.getlist("id[]"):
                try:
                    id_tipo = int(id_tipo)
                except ValueError:
                    continue
                dados, erro = ler(request.form.get(f"nome_{id_tipo}"),
                                  request.form.get(f"vale_{id_tipo}"),
                                  request.form.get(f"ordem_{id_tipo}"))
                if erro:
                    erros.append(erro)
                else:
                    alteracoes.append((id_tipo, dados, request.form.get(f"ativo_{id_tipo}") == "1"))
            novo = None
            if (request.form.get("nome_novo") or "").strip():
                dados, erro = ler(request.form.get("nome_novo"), request.form.get("vale_novo"),
                                  request.form.get("ordem_novo"))
                if erro:
                    erros.append(erro)
                else:
                    novo = dados

            nomes = [d[0].upper() for _, d, _ in alteracoes] + ([novo[0].upper()] if novo else [])
            if len(nomes) != len(set(nomes)):
                erros.append("Há dois tipos com o mesmo nome.")
            if erros:
                for e in dict.fromkeys(erros):
                    flash(e, "error")
                return redirect(url_for("rh.fardamentos_configuracoes_tipos"))

            for id_tipo, (nome, unidade, ordem), ativo in alteracoes:
                cur.execute("""
                    UPDATE fardamentos_tipos
                       SET nome = %s, id_unidade_administrativa = %s, ordem = %s,
                           ativo = %s, atualizado_em = now()
                     WHERE id_tipo_fardamento = %s AND cod_empresa = %s
                """, (nome, unidade, ordem, ativo, id_tipo, cod_empresa))
            if novo:
                cur.execute("""
                    INSERT INTO fardamentos_tipos (cod_empresa, nome, id_unidade_administrativa, ordem)
                    VALUES (%s, %s, %s, %s)
                """, (cod_empresa, *novo))
            conn.commit()
            flash("Tipos de fardamento gravados.", "success")
            return redirect(url_for("rh.fardamentos_configuracoes_tipos"))

        cur.execute("""
            SELECT t.id_tipo_fardamento, t.nome, t.id_unidade_administrativa, t.ativo, t.ordem,
                   (SELECT COUNT(*) FROM fardamentos_pedidos_itens i
                     WHERE i.id_tipo_fardamento = t.id_tipo_fardamento) AS usos
              FROM fardamentos_tipos t
             WHERE t.cod_empresa = %s
             ORDER BY t.ordem, t.nome
        """, (cod_empresa,))
        tipos = cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

    return render_template(
        "fardamentos/configuracoes_tipos.html",
        nome_empresa=session.get("nome_empresa", ""),
        tipos=tipos, unidades=unidades,
        url_voltar=url_for("rh.fardamentos_configuracoes"), texto_voltar="← Voltar",
    )


@rh_bp.route("/fardamentos/configuracoes/bloqueio", methods=["POST"])
@permissao_obrigatoria("RH", "CONFIGURAR_FARDAMENTOS", redirecionar_para="rh.fardamentos_menu")
def fardamentos_configuracoes_bloqueio():
    """Liga/desliga o bloqueio de pedidos da empresa (checkbox de Configurações)."""
    bloquear = request.form.get("pedidos_bloqueados") == "1"
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            INSERT INTO fardamentos_parametros (cod_empresa, pedidos_bloqueados, alterado_em, alterado_por)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (cod_empresa) DO UPDATE
               SET pedidos_bloqueados = EXCLUDED.pedidos_bloqueados,
                   alterado_em = EXCLUDED.alterado_em,
                   alterado_por = EXCLUDED.alterado_por,
                   atualizado_em = now()
        """, (_cod_empresa(), bloquear, _agora_br().replace(tzinfo=None),
              session.get("nome_usuario")))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    flash("Pedidos de fardamento bloqueados." if bloquear else "Pedidos de fardamento liberados.",
          "success")
    return redirect(url_for("rh.fardamentos_configuracoes"))
