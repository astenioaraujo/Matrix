"""Conferência diária de Caixas e Saldos (só leitura), separada por área.

    python3 conferencia_diaria.py [--empresa EMP010] [--hoje AAAA-MM-DD] [--incluir-ontem]

Período: da segunda-feira da semana até ontem e, no começo da semana, pelo
menos os dois últimos dias úteis. Feriado (saldos_feriados) é pulado. Caixas
confere também sábado, domingo e feriado que caírem no período; Saldos, só
dia útil. O último dia útil ainda está sendo digitado hoje: fica de fora (só sai
com --incluir-ontem) e entra na conferência do dia seguinte.
Nada é gravado: a sessão é revertida no fim, e as tabelas temporárias servem
só para refazer o Em Trânsito como ele era no dia do saldo.
"""
import argparse
from collections import defaultdict
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from psycopg2.extras import RealDictCursor

from conferencia_fluxo import conferir_fluxo
from db import get_connection
from services.estoques_service import tanques_sem_medicao, totais_estoque_rs

LIMITE_FALTA = 100          # R$: soma das formas x TOTAL CX
LIMITE_VENDA = 500          # R$: TOTAL CX x WebPostos + lubrificantes
LIMITE_LITROS = 100
LIMITE_IMPORTADO = 300      # R$: valor em Saldos x origem
LIMITE_BANCO = 100          # R$: banco x sistema
LIMITE_CONTA_NEGATIVA = -500000
FERIADOS_FIXOS = {(1, 1), (4, 21), (5, 1), (9, 7), (10, 12), (11, 2), (11, 15), (11, 20), (12, 25)}
SEMANA = ["segunda", "terça", "quarta", "quinta", "sexta", "sábado", "domingo"]


def rs(v):
    return f"{v:,.2f}".replace(",", "_").replace(".", ",").replace("_", ".")


def dia(d):
    return f"{d:%d/%m} ({SEMANA[d.weekday()]})"


def eh_util(d, feriados):
    return d.weekday() < 5 and d not in feriados and (d.month, d.day) not in FERIADOS_FIXOS


def periodo(hoje, feriados):
    """(início, fim, dias úteis): da segunda até ontem, no mínimo dois dias úteis."""
    ontem = hoje - timedelta(days=1)
    uteis, d = [], ontem
    segunda = hoje - timedelta(days=hoje.weekday())
    while len(uteis) < 2 or d >= segunda:
        if eh_util(d, feriados):
            uteis.append(d)
        d -= timedelta(days=1)
    return min(uteis), ontem, sorted(uteis)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--empresa", default="EMP010")
    ap.add_argument("--hoje", type=date.fromisoformat,
                    default=datetime.now(ZoneInfo("America/Recife")).date())
    ap.add_argument("--incluir-ontem", action="store_true")
    a = ap.parse_args()
    emp = a.empresa

    conn = get_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)

    def q(sql, *p):
        cur.execute(sql, p)
        return cur.fetchall()

    try:
        cur.execute("SET statement_timeout = '60s'")
        feriados = {r["data"] for r in q("SELECT data FROM saldos_feriados WHERE cod_empresa=%s", emp)}
        ini, fim, uteis = periodo(a.hoje, feriados)
        dias = [ini + timedelta(days=i) for i in range((fim - ini).days + 1)]

        areas, nome, area_de = {}, {}, {}
        for r in q("""SELECT a.id_area, a.nome_area, f.cod_filial, f.nome_filial
                        FROM areas a
                        JOIN areas_filiais af ON af.cod_empresa=a.cod_empresa AND af.id_area=a.id_area
                        JOIN filiais f ON f.cod_empresa=a.cod_empresa AND f.cod_filial=af.cod_filial
                       WHERE a.cod_empresa=%s AND a.ativo AND f.ativo
                       ORDER BY a.nome_area, af.ordem, f.cod_filial""", emp):
            # Filial em mais de uma área: fica a primeira.
            if r["cod_filial"] in area_de:
                continue
            areas[r["id_area"]] = r["nome_area"]
            nome[r["cod_filial"]] = r["nome_filial"]
            area_de[r["cod_filial"]] = r["id_area"]
        filiais = list(area_de)

        achados = defaultdict(list)       # (area, modulo, data) -> linhas

        def anota(f, modulo, d, texto):
            achados[(area_de[f], modulo, d)].append(f"{nome[f]}: {texto}")

        def mapa(sql, *p):
            return {(r["data"], r["cod_filial"]): float(r["v"] or 0) for r in q(sql, *p)}

        # ---------------- CAIXAS ----------------
        formas = mapa("""SELECT data, cod_filial, SUM(valor) v FROM caixas_lancamentos
                          WHERE cod_empresa=%s AND data BETWEEN %s AND %s GROUP BY 1,2""", emp, ini, fim)
        total = mapa("""SELECT data, cod_filial, valor v FROM caixas_total_cx
                         WHERE cod_empresa=%s AND data BETWEEN %s AND %s""", emp, ini, fim)
        venda, litros = {}, {}
        for r in q("""SELECT data, cod_filial, SUM(valor) v, SUM(quantidade) l FROM vendas_diarias
                       WHERE cod_empresa=%s AND data BETWEEN %s AND %s AND NOT venda_extra
                       GROUP BY 1,2""", emp, ini, fim):
            venda[(r["data"], r["cod_filial"])] = float(r["v"] or 0)
            litros[(r["data"], r["cod_filial"])] = float(r["l"] or 0)

        def controle(trecho):
            return mapa("""SELECT v.data, v.cod_filial, SUM(v.valor) v FROM caixas_controles_valores v
                             JOIN caixas_controles_adicionais c ON c.id=v.id_controle
                            WHERE v.cod_empresa=%s AND v.data BETWEEN %s AND %s AND c.nome ILIKE %s
                            GROUP BY 1,2""", emp, ini, fim, trecho)
        lub, lit_caixa = controle("VENDA DE LUBRIFICANTE%"), controle("LITRAGEM%")
        obs = {(r["data"], r["cod_filial"]): " ".join(r["observacao"].split())
               for r in q("""SELECT data, cod_filial, observacao FROM caixas_observacoes_dia
                              WHERE cod_empresa=%s AND data BETWEEN %s AND %s
                                AND COALESCE(observacao,'') <> ''""", emp, ini, fim)
               if "NOTA/VALE BEM MAIOR" not in r["observacao"].upper()}

        for d in dias:
            for f in filiais:
                k = (d, f)
                nota = f' [observação: "{obs[k]}"]' if k in obs else ""
                if not formas.get(k):
                    anota(f, "Caixas", d, "caixa sem lançamento" + nota)
                    continue
                falta = formas[k] - total.get(k, 0)
                if abs(falta) > LIMITE_FALTA:
                    anota(f, "Caixas", d, f"{'falta' if falta < 0 else 'sobra'} de caixa de R$ {rs(abs(falta))}")
                if k not in venda:
                    anota(f, "Caixas", d, "sem venda importada do WebPostos para comparar")
                    continue
                dif = total.get(k, 0) - venda[k] - lub.get(k, 0)
                if abs(dif) > LIMITE_VENDA:
                    viz = [x for x in (d - timedelta(1), d + timedelta(1)) if (x, f) in venda and formas.get((x, f))
                           and abs(dif + total.get((x, f), 0) - venda[(x, f)] - lub.get((x, f), 0)) < 5]
                    extra = f" (compensa com {viz[0]:%d/%m}: turno entre os dois dias)" if viz else ""
                    anota(f, "Caixas", d, f"TOTAL CX R$ {rs(abs(dif))} {'acima' if dif > 0 else 'abaixo'} "
                                          f"do WebPostos + lubrificantes{extra}{nota}")
                dl = lit_caixa.get(k, 0) - litros[k]
                if not lit_caixa.get(k):
                    anota(f, "Caixas", d, "litragem não informada")
                elif abs(dl) > LIMITE_LITROS:
                    anota(f, "Caixas", d, f"litragem {rs(abs(dl))} L {'acima' if dl > 0 else 'abaixo'} do WebPostos")

        # ---------------- SALDOS ----------------
        ind = {}
        for r in q("""SELECT id_indicador_recebivel i, nome, COALESCE(origem_estoque, origem_cr) o
                        FROM indicadores_recebiveis WHERE cod_empresa=%s AND ativo""", emp):
            if r["o"]:
                ind[r["o"]] = (r["i"], r["nome"])
        receb = {(r["data"], r["cod_filial"], r["i"]): float(r["v"] or 0) for r in q(
            """SELECT data, cod_filial, id_indicador_recebivel i, valor_banco v FROM saldos_recebiveis
                WHERE cod_empresa=%s AND data = ANY(%s)""", emp, uteis)}
        info = {(r["data"], r["cod_filial"]): r for r in q(
            "SELECT * FROM valores_informados WHERE cod_empresa=%s AND data = ANY(%s)", emp, uteis)}

        # Em Trânsito é o de hoje, não o do dia: os descarregos feitos depois já
        # saíram dele. As cópias temporárias encobrem as tabelas reais só nesta
        # conexão e guardam os descarregos até o dia do saldo.
        q_compras = "SELECT * FROM public.compras_combustiveis WHERE cod_empresa=%s"
        cur.execute("CREATE TEMP TABLE compras_combustiveis AS " + q_compras, (emp,))
        cur.execute("CREATE TEMP TABLE descarregos_combustiveis AS "
                    "SELECT * FROM public.descarregos_combustiveis WHERE false")

        for d in uteis:
            cur.execute("TRUNCATE pg_temp.compras_combustiveis, pg_temp.descarregos_combustiveis")
            cur.execute("INSERT INTO pg_temp.compras_combustiveis " + q_compras, (emp,))
            cur.execute("""UPDATE pg_temp.compras_combustiveis SET status='ABERTA' WHERE id_compra IN
                           (SELECT id_compra FROM public.descarregos_combustiveis
                             WHERE cod_empresa=%s AND data_descarrego > %s)""", (emp, d))
            cur.execute("""INSERT INTO pg_temp.descarregos_combustiveis
                           SELECT * FROM public.descarregos_combustiveis
                            WHERE cod_empresa=%s AND data_descarrego <= %s""", (emp, d))
            certo = totais_estoque_rs(cur, emp, d + timedelta(1), filiais)
            sem_medicao = {x["nome_filial"] for x in
                           tanques_sem_medicao(cur, emp, d + timedelta(1), filiais)
                           if x["em_operacao"]}

            cr = {}
            for origem, imp, tab, desloca in (("CARTOES", "cartoes_importacoes", "cartoes_filiais", 0),
                                              ("FIADO", "fiado_importacoes", "fiado_filiais", 1)):
                linhas = q(f"""SELECT f.cod_filial, SUM(t.saldo) v FROM {imp} i
                                 JOIN {tab} t ON t.id_importacao=i.id
                                 JOIN filiais f ON f.cod_empresa=i.cod_empresa
                                  AND UPPER(f.nome_filial_importacao)=t.nome_filial_import
                                WHERE i.cod_empresa=%s AND i.data_referencia=%s GROUP BY 1""",
                           emp, d + timedelta(desloca))
                cr[origem] = {r["cod_filial"]: float(r["v"] or 0) for r in linhas} if linhas else None

            for ia, na in areas.items():
                da_area = [f for f in filiais if area_de[f] == ia]
                for origem, (i, rotulo) in ind.items():
                    if not any((d, f, i) in receb for f in da_area):
                        achados[(ia, "Saldos", d)].append(f"{rotulo}: linha não lançada na área")
                        continue
                    if origem in cr and cr[origem] is None:
                        achados[(ia, "Saldos", d)].append(f"{rotulo}: não há importação no CR para comparar")
                        continue
                    for f in da_area:
                        if origem == "ESTOQUE" and nome[f] in sem_medicao:
                            continue
                        v = (cr[origem].get(f, 0) if origem in cr else certo[f][origem])
                        g = receb.get((d, f, i), 0)
                        if abs(g - v) > LIMITE_IMPORTADO:
                            anota(f, "Saldos", d, f"{rotulo} está R$ {rs(g)}; na origem R$ {rs(v)} "
                                                  f"(diferença {rs(g - v)})")
                for f in da_area:
                    r = info.get((d, f))
                    if not r:
                        continue
                    g, v = float(r["perdas_sobras"] or 0), -certo[f]["PERDA_SOBRA"]
                    if nome[f] not in sem_medicao and abs(g - v) > LIMITE_IMPORTADO:
                        anota(f, "Saldos", d, f"Perdas(+)/Sobras(-) está {rs(g)}; em Operações {rs(v)}")
                    for campo in ("despesas", "despesas_caixa"):
                        if float(r[campo] or 0) > 0:
                            anota(f, "Saldos", d, f"{campo.replace('_', ' ')} com sinal trocado: {rs(float(r[campo]))}")
            for n in sorted(sem_medicao):
                f = next((x for x in filiais if nome[x] == n), None)
                if f:
                    anota(f, "Saldos", d, f"sem medição completa em {d + timedelta(1):%d/%m} (estoque e perdas não conferidos)")

            # Empréstimos: na rede têm que somar zero.
            emp_dia = {f: float(info[(d, f)]["emprestimos_devolucoes"] or 0) for f in filiais if (d, f) in info}
            soma = sum(emp_dia.values())
            if abs(soma) > LIMITE_BANCO:
                quem = ", ".join(f"{nome[f]} {rs(v)}" for f, v in emp_dia.items() if v)
                achados[("REDE", "Saldos", d)].append(
                    f"Empréstimos/devoluções não fecham: sobram R$ {rs(soma)} (lançado: {quem})")

        # Banco x sistema
        sem_sistema = defaultdict(list)
        for r in q("""SELECT s.data, s.cod_filial, c.banco, s.saldo_banco b, s.saldo_sistema s
                        FROM saldos_bancarios s JOIN contas_bancarias c USING (id_conta_bancaria)
                       WHERE s.cod_empresa=%s AND s.data = ANY(%s) ORDER BY 1,2,3""", emp, uteis):
            f, b, s = r["cod_filial"], float(r["b"] or 0), float(r["s"] or 0)
            if f not in area_de:
                continue
            if b < LIMITE_CONTA_NEGATIVA:
                anota(f, "Saldos", r["data"], f"{r['banco']} com saldo de {rs(b)}")
            if abs(b) > 5 and s == 0:
                sem_sistema[(area_de[f], r["data"])].append(f"{nome[f]} {r['banco']}")
            elif abs(b - s) > LIMITE_BANCO:
                anota(f, "Saldos", r["data"], f"{r['banco']}: banco {rs(b)}, sistema {rs(s)} (diferença {rs(b - s)})")
        for (ia, d), l in sem_sistema.items():
            achados[(ia, "Saldos", d)].append(f"Saldo do sistema em branco em {len(l)} conta(s): " + ", ".join(l))

        # ---------------- FLUXO DE CAIXA ----------------
        aberto = uteis[-1]           # o que as áreas digitam hoje
        fechados = [d for d in dias if d < aberto]
        avisos = []
        conferir_fluxo(q, emp, fechados, [d for d in uteis if d < aberto],
                       lambda d: eh_util(d, feriados), nome, anota, avisos)

        # ---------------- RELATÓRIO ----------------
        print(f"CONFERÊNCIA {emp} - feita em {dia(a.hoje)}")
        print("Saldos: " + ", ".join(dia(d) for d in uteis if d < aberto)
              + f" | Caixas: {fechados[0]:%d/%m} a {fechados[-1]:%d/%m}")
        print(f"{dia(aberto)} em diante ainda está em digitação: entra na próxima conferência.")
        for aviso in avisos:
            print(aviso)
        blocos = [("DIAS FECHADOS", fechados)]
        if a.incluir_ontem:
            blocos.append(("EM DIGITAÇÃO", [d for d in dias if d >= aberto]))
        for titulo, conj in blocos:
            print(f"\n######## {titulo}")
            for ia, na in list(areas.items()) + [("REDE", "Rede (entre áreas)")]:
                print(f"\n=== {na}")
                vazio = True
                for modulo in ("Saldos", "Caixas", "Fluxo"):
                    for d in conj:
                        for t in achados.get((ia, modulo, d), []):
                            print(f"  {modulo} {d:%d/%m} - {t}")
                            vazio = False
                if vazio:
                    print("  nada encontrado")
    finally:
        conn.rollback()
        conn.close()


if __name__ == "__main__":
    main()
