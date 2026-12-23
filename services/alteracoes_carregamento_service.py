"""O que mudou em cada carregamento da Logística, em texto, e quem já viu.

Quem grava (routes/logistica_routes.py) tira a fotografia do pedido antes de
mexer (`fotografar`) e, depois, chama `registrar`, que compara e guarda o texto
na mesma transação. Entra o conteúdo do pedido: cabeçalho, composição,
transportadora e fechar/reabrir. Estágio, QR Code e comprovante ficam de fora:
têm coluna e histórico próprios, e mudam todo dia sem o pedido mudar.
"""
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from flask import session
from psycopg2.extras import Json, RealDictCursor

# A tela da Logística grava sozinha a cada tecla: as gravações seguidas do
# mesmo usuário viram uma alteração só.
MINUTOS_MESMA_ALTERACAO = 30
# Reabrir a tela dentro deste prazo (filtro, setas, voltar do detalhe) é a mesma
# consulta, para o "visto em" mostrar a anterior de verdade.
MINUTOS_MESMA_CONSULTA = 30

CAMPOS = (
    ("data_pedido", "Data do pedido"),
    ("data_carregamento", "Data do carregamento"),
    ("distribuidora", "Distribuidora"),
    ("motorista", "Motorista"),
    ("carreta", "Carreta"),
    ("cavalo", "Cavalo"),
    ("transportadora", "Transportadora"),
    ("base", "Base"),
    ("terminal", "Terminal"),
    ("tipo_frete", "Tipo de frete"),
    ("observacao", "Observação"),
)


def _cursor(cur):
    """Cursor de dicionário na mesma transação de quem chamou."""
    return cur.connection.cursor(cursor_factory=RealDictCursor)


def fotografar(cur, ids):
    """{id_carregamento: o pedido como está agora}, com nomes no lugar dos ids."""
    ids = list(ids)
    if not ids:
        return {}
    with _cursor(cur) as c:
        c.execute("""
            SELECT c.id_carregamento, c.situacao,
                   to_char(c.data_pedido, 'DD/MM/YYYY') AS data_pedido,
                   to_char(c.data_carregamento, 'DD/MM/YYYY') AS data_carregamento,
                   f.nome_fornecedor AS distribuidora, m.nome AS motorista,
                   ca.placa AS carreta, cv.placa AS cavalo, t.nome_curto AS transportadora,
                   c.base, c.terminal, c.tipo_frete, c.observacao,
                   COALESCE((
                       SELECT json_agg(json_build_object(
                                  'posto', COALESCE(fi.nome_filial, 'sem posto'),
                                  'produto', COALESCE(co.descricao, 'sem produto'),
                                  'quantidade', i.quantidade::text,
                                  'preco', i.preco_unitario::text,
                                  'codigo', i.codigo) ORDER BY i.ordem, i.id_carregamento_item)
                       FROM logistica_carregamentos_itens i
                       LEFT JOIN filiais fi
                         ON fi.cod_empresa = i.cod_empresa AND fi.cod_filial = i.cod_filial
                       LEFT JOIN combustiveis co
                         ON co.cod_empresa = i.cod_empresa
                        AND btrim(co.cod_produto::text) = btrim(i.cod_produto)
                       WHERE i.id_carregamento = c.id_carregamento), '[]'::json) AS itens
            FROM logistica_carregamentos c
            LEFT JOIN fornecedores_combustiveis f ON f.id_fornecedor = c.id_fornecedor
            LEFT JOIN logistica_motoristas m ON m.id_motorista = c.id_motorista
            LEFT JOIN logistica_carretas ca ON ca.id_carreta = c.id_carreta
            LEFT JOIN logistica_cavalos cv ON cv.id_cavalo = c.id_cavalo
            LEFT JOIN logistica_transportadoras t ON t.id_transportadora = c.id_transportadora
            WHERE c.id_carregamento = ANY(%s)
        """, (ids,))
        return {r["id_carregamento"]: dict(r) for r in c.fetchall()}


def _br(valor, casas):
    return f"{valor:,.{casas}f}".replace(",", "_").replace(".", ",").replace("_", ".")


def _litros(valor):
    return _br(valor, 0 if valor == valor.to_integral_value() else 3) + " L"


def _reais(valor):
    return "R$ " + _br(valor, 2 if valor == round(valor, 2) else 4)


def _composicao(foto):
    """Soma por posto × produto (a mesma dupla pode vir em mais de uma linha)."""
    grupos = {}
    for i in foto["itens"]:
        g = grupos.setdefault((i["posto"], i["produto"]), {"qtd": Decimal(0), "precos": set(), "codigos": set()})
        g["qtd"] += Decimal(i["quantidade"] or 0)
        if i["preco"]:
            g["precos"].add(Decimal(i["preco"]))
        if i["codigo"]:
            g["codigos"].add(i["codigo"])
    return grupos


def descrever(antes, depois):
    """As diferenças entre duas fotografias, uma frase por mudança."""
    linhas = []
    for campo, rotulo in CAMPOS:
        de, para = antes.get(campo) or "", depois.get(campo) or ""
        if de != para:
            linhas.append(f"{rotulo}: {de or 'em branco'} → {para or 'em branco'}")

    a, d = _composicao(antes), _composicao(depois)
    for chave in list(a) + [k for k in d if k not in a]:
        nome = " · ".join(chave)
        if chave not in d:
            linhas.append(f"Retirado: {nome}, {_litros(a[chave]['qtd'])}")
            continue
        if chave not in a:
            linhas.append(f"Incluído: {nome}, {_litros(d[chave]['qtd'])}")
            continue
        x, y = a[chave], d[chave]
        if x["qtd"] != y["qtd"]:
            linhas.append(f"{nome}: quantidade {_litros(x['qtd'])} → {_litros(y['qtd'])}")
        for campo, rotulo, formato in (("precos", "preço", _reais), ("codigos", "código", str)):
            if x[campo] != y[campo]:
                de, para = (" e ".join(formato(v) for v in sorted(g[campo])) or "em branco" for g in (x, y))
                linhas.append(f"{nome}: {rotulo} {de} → {para}")

    if antes["situacao"] != depois["situacao"]:
        linhas.append("Carregamento fechado" if depois["situacao"] == "FECHADO"
                      else "Carregamento reaberto para alteração")
    return linhas


def registrar(cur, cod_empresa, antes):
    """Compara `antes` (de `fotografar`) com o que está gravado e guarda o texto.
    Não dá commit: vale junto com a gravação de quem chamou."""
    depois = fotografar(cur, antes)
    with _cursor(cur) as c:
        for id_carregamento, foto in antes.items():
            if id_carregamento not in depois or foto == depois[id_carregamento]:
                continue
            # Continua a alteração anterior? Só se for do mesmo usuário, recente
            # e ninguém tiver visto o pedido depois dela.
            c.execute("""
                SELECT a.id_alteracao, a.antes
                FROM logistica_carregamentos_alteracoes a
                WHERE a.id_alteracao = (
                        SELECT id_alteracao FROM logistica_carregamentos_alteracoes
                        WHERE id_carregamento = %s
                        ORDER BY atualizado_em DESC, id_alteracao DESC LIMIT 1)
                  AND a.id_usuario IS NOT DISTINCT FROM %s
                  AND a.atualizado_em > clock_timestamp()::timestamp - make_interval(mins => %s)
                  AND NOT EXISTS (
                        SELECT 1 FROM logistica_carregamentos_vistos v
                        WHERE v.id_carregamento = a.id_carregamento AND v.ultimo_em >= a.atualizado_em)
            """, (id_carregamento, session.get("id_usuario"), MINUTOS_MESMA_ALTERACAO))
            anterior = c.fetchone()
            texto = "\n".join(descrever(anterior["antes"] if anterior else foto, depois[id_carregamento]))
            if anterior and texto:
                c.execute("""
                    UPDATE logistica_carregamentos_alteracoes
                    SET texto = %s, atualizado_em = clock_timestamp()::timestamp
                    WHERE id_alteracao = %s
                """, (texto, anterior["id_alteracao"]))
            elif anterior:      # voltou ao que era, sem ninguém ter visto
                c.execute("DELETE FROM logistica_carregamentos_alteracoes WHERE id_alteracao = %s",
                          (anterior["id_alteracao"],))
            elif texto:
                c.execute("""
                    INSERT INTO logistica_carregamentos_alteracoes
                        (cod_empresa, id_carregamento, texto, antes, id_usuario, nome_usuario,
                         criado_em, atualizado_em)
                    VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp()::timestamp, clock_timestamp()::timestamp)
                """, (cod_empresa, id_carregamento, texto, Json(foto),
                      session.get("id_usuario"), session.get("nome_usuario")))


def _hora_br(momento):
    return momento.replace(tzinfo=ZoneInfo("UTC")).astimezone(ZoneInfo("America/Recife"))


def marcar_vistos(cur, cod_empresa, id_usuario, ids):
    """Anota que o usuário viu estes carregamentos agora e devolve, de cada um,
    visto_em (a consulta anterior; na primeira vez, a de agora), ciente_ate e
    ciencia_em. Ver não é dar ciência: ciente_ate só nasce aqui, na primeira vez,
    com uma folga para a gravação que ainda não tinha terminado."""
    if not ids:
        return {}
    with _cursor(cur) as c:
        c.execute("""
            INSERT INTO logistica_carregamentos_vistos AS v (cod_empresa, id_carregamento, id_usuario, ciente_ate)
            SELECT %(emp)s, x, %(usu)s, now()::timestamp - interval '10 seconds' FROM unnest(%(ids)s::int[]) AS x ORDER BY x
            ON CONFLICT (id_carregamento, id_usuario) DO UPDATE SET
                anterior_em = CASE WHEN v.consulta_em < now()::timestamp - make_interval(mins => %(min)s)
                                   THEN v.consulta_em ELSE v.anterior_em END,
                consulta_em = CASE WHEN v.consulta_em < now()::timestamp - make_interval(mins => %(min)s)
                                   THEN now()::timestamp ELSE v.consulta_em END,
                ultimo_em = now()::timestamp
            RETURNING id_carregamento, COALESCE(anterior_em, consulta_em) AS visto_em, ciente_ate, ciencia_em
        """, {"emp": cod_empresa, "usu": id_usuario, "ids": list(ids), "min": MINUTOS_MESMA_CONSULTA})
        return {r["id_carregamento"]: r for r in c.fetchall()}


def dar_ciencia(cur, cod_empresa, id_usuario, id_carregamento, ate):
    """O usuário está ciente das alterações feitas até `ate` (a mais recente que a
    tela mostrava): o que mudar depois, ou mudou sem ele ver, continua vermelho.
    Devolve False se a data não serve ou ele nunca viu o pedido."""
    try:
        ate = datetime.fromisoformat(str(ate))
    except ValueError:
        return False
    if ate.tzinfo:
        return False
    with _cursor(cur) as c:
        c.execute("""
            UPDATE logistica_carregamentos_vistos
            SET ciente_ate = GREATEST(ciente_ate, LEAST(%s, clock_timestamp()::timestamp)),
                ciencia_em = clock_timestamp()::timestamp
            WHERE cod_empresa = %s AND id_usuario = %s AND id_carregamento = %s
        """, (ate, cod_empresa, id_usuario, id_carregamento))
        return c.rowcount == 1


def ler_vistos(cur, id_usuario, ids):
    """O mesmo de marcar_vistos, sem marcar."""
    with _cursor(cur) as c:
        c.execute("""
            SELECT id_carregamento, COALESCE(anterior_em, consulta_em) AS visto_em, ciente_ate, ciencia_em
            FROM logistica_carregamentos_vistos
            WHERE id_usuario = %s AND id_carregamento = ANY(%s)
        """, (id_usuario, list(ids)))
        return {r["id_carregamento"]: r for r in c.fetchall()}


def alteracoes(cur, ids, vistos=None):
    """{id_carregamento: [alterações, da mais recente à mais antiga]}. `nova` =
    da qual o usuário (`vistos`) ainda não deu ciência."""
    vistos = vistos or {}
    saida = {i: [] for i in ids}
    if not saida:
        return saida
    with _cursor(cur) as c:
        c.execute("""
            SELECT id_carregamento, texto, nome_usuario, atualizado_em
            FROM logistica_carregamentos_alteracoes
            WHERE id_carregamento = ANY(%s)
            ORDER BY atualizado_em DESC, id_alteracao DESC
        """, (list(saida),))
        for r in c.fetchall():
            visto = vistos.get(r["id_carregamento"])
            saida[r["id_carregamento"]].append({
                "linhas": r["texto"].split("\n"),
                "nome": r["nome_usuario"] or "",
                "quando": _hora_br(r["atualizado_em"]).strftime("%d/%m/%Y às %Hh%M"),
                "momento": r["atualizado_em"].isoformat(),
                "nova": bool(visto and r["atualizado_em"] > visto["ciente_ate"]),
            })
    return saida


def anexar_alteracoes(cur, cod_empresa, id_usuario, lista):
    """Marca a lista como vista e põe em cada carregamento `visto_br`,
    `ciencia_br` e `alteracoes_novas` (as que ainda esperam a ciência)."""
    ids = [c["id_carregamento"] for c in lista]
    vistos = marcar_vistos(cur, cod_empresa, id_usuario, ids)
    todas = alteracoes(cur, ids, vistos)
    for c in lista:
        v = vistos[c["id_carregamento"]]
        c["visto_br"] = _hora_br(v["visto_em"]).strftime("%d/%m às %Hh%M")
        c["ciencia_br"] = _hora_br(v["ciencia_em"]).strftime("%d/%m às %Hh%M") if v["ciencia_em"] else ""
        c["alteracoes_novas"] = [a for a in todas[c["id_carregamento"]] if a["nova"]]
