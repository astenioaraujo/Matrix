"""Estágio do carregamento a partir dos descarregos de Operações (31/12/2026).

Com algum descarrego lançado o carregamento passa sozinho a Em trânsito; com
todos os postos descarregados, a Entregue. Daí em diante o pedido fica travado:
à mão só se passa de Entregue para Finalizado. Finalizado nunca é tocado.
Excluídos todos os descarregos, a trava sai e o estágio fica onde estava, para
ser corrigido à mão.
"""
from services.compras_da_logistica_service import descarregos_dos_carregamentos

ESTAGIO_EM_TRANSITO = 5
ESTAGIO_ENTREGUE = 6
ESTAGIO_FINALIZADO = 7
QUEM_AUTOMATICO = "Automático (descarrego)"


def estagio_dos_descarregos(desc):
    """O estágio que os descarregos impõem, ou None sem nenhum descarrego."""
    if not desc or not any(i["descarregado"] for i in desc["itens"]):
        return None
    return ESTAGIO_EM_TRANSITO if desc["faltam"] else ESTAGIO_ENTREGUE


def estagios_permitidos(desc):
    """Os estágios que ainda se escolhem à mão. None = pedido livre, todos."""
    automatico = estagio_dos_descarregos(desc)
    if automatico is None:
        return None
    return {automatico, ESTAGIO_FINALIZADO} if automatico == ESTAGIO_ENTREGUE else {automatico}


def fora_do_estagio(carregamento, desc):
    automatico = estagio_dos_descarregos(desc)
    return (automatico is not None and carregamento["situacao"] == "FECHADO"
            and carregamento["estagio"] not in (automatico, ESTAGIO_FINALIZADO))


def descarregos_por_id(cur, cod_empresa, ids):
    """Os descarregos só destes carregamentos ({id: ...}, como na lista)."""
    ids = list(ids)
    if not ids:
        return {}
    cur.execute("""SELECT DISTINCT data_pedido FROM logistica_carregamentos
                   WHERE cod_empresa = %s AND id_carregamento = ANY(%s) AND situacao = 'FECHADO'""",
                (cod_empresa, ids))
    descs = descarregos_dos_carregamentos(cur, cod_empresa, sorted(r["data_pedido"] for r in cur.fetchall()))
    return {i: descs[i] for i in ids if i in descs}


def sincronizar_estagios(cur, cod_empresa, dias, id_usuario=None, quem=QUEM_AUTOMATICO):
    """Põe no estágio certo os carregamentos com pedido nesses dias. Sem commit.
    Devolve quantos mudaram."""
    dias = sorted(set(dias))
    # trava ANTES de ler os descarregos: de dois lançados ao mesmo tempo, o
    # segundo enxerga o primeiro, e o último posto fecha em Entregue
    cur.execute("""
        SELECT id_carregamento, estagio, situacao FROM logistica_carregamentos
        WHERE cod_empresa = %s AND data_pedido = ANY(%s) AND situacao = 'FECHADO' AND estagio <> %s
        ORDER BY id_carregamento FOR UPDATE
    """, (cod_empresa, dias, ESTAGIO_FINALIZADO))
    carregamentos = cur.fetchall()
    if not carregamentos:
        return 0
    descs = descarregos_dos_carregamentos(cur, cod_empresa, dias)
    mudaram = 0
    for c in carregamentos:
        desc = descs.get(c["id_carregamento"])
        if not fora_do_estagio(c, desc):
            continue
        novo = estagio_dos_descarregos(desc)
        cur.execute("""
            UPDATE logistica_carregamentos
            SET estagio = %s, estagio_em = NOW(), id_usuario_estagio = %s, nome_estagio = %s, atualizado_em = NOW()
            WHERE id_carregamento = %s
        """, (novo, id_usuario, quem, c["id_carregamento"]))
        cur.execute("""
            INSERT INTO logistica_carregamentos_estagios
                (cod_empresa, id_carregamento, estagio_anterior, estagio, id_usuario, nome_usuario)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (cod_empresa, c["id_carregamento"], c["estagio"], novo, id_usuario, quem))
        mudaram += 1
    return mudaram


def sincronizar_pela_compra(cur, cod_empresa, id_compra, id_usuario=None, nome=None):
    """Chamada a cada gravação que mexe no saldo de uma compra. Falha aqui não
    derruba o descarrego: desfaz só esta parte, e a lista de Acompanhar acerta
    o estágio na próxima abertura."""
    cur.execute("SAVEPOINT estagio_descarrego")
    try:
        cur.execute("""
            SELECT COALESCE(c.data_pedido, cc.data_compra) AS dia
            FROM compras_combustiveis cc
            LEFT JOIN logistica_compras_operacoes v ON v.id_compra = cc.id_compra
            LEFT JOIN logistica_carregamentos c ON c.id_carregamento = v.id_carregamento
            WHERE cc.cod_empresa = %s AND cc.id_compra = %s
        """, (cod_empresa, id_compra))
        linha = cur.fetchone()
        if linha:
            quem = f"{nome} (descarrego)" if nome else QUEM_AUTOMATICO
            sincronizar_estagios(cur, cod_empresa, [linha["dia"]], id_usuario, quem)
        cur.execute("RELEASE SAVEPOINT estagio_descarrego")
    except Exception as e:
        cur.execute("ROLLBACK TO SAVEPOINT estagio_descarrego")
        print(f"[logistica] estágio pelos descarregos não atualizado (compra {id_compra}): {e}")
