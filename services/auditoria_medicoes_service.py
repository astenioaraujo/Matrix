"""Auditar Medições: diz, tanque a tanque, se a medição de um dia está errada.
Só leitura, nada gravado.

A conta é a de Perdas e Sobras: esperado = medição da véspera + descarrego da
véspera − venda da véspera; diferença = medido − esperado. Só que diferença
grande não quer dizer medição errada: pode ser a venda, o descarrego, a medição
da véspera ou uma perda de verdade. Para separar:

- Só se confere depois que as vendas da véspera subiram (regra do cliente), e
  importadas com o dia já encerrado: venda pela metade daria erro falso.
- Limite por tanque: 4 × a oscilação comum dele (mediana das diferenças dos 60
  dias anteriores), entre 200 e 500 L. Dentro do limite, a medição está certa.
- Venda ou descarrego: se a conta fecha com o que o posto informou na própria
  medição, o erro é do lançamento, não da medição.
- Véspera: se a diferença só desfaz a da véspera, errada era a da véspera.
- Dia seguinte: se ele desfaz a diferença, a medição estava ERRADA; se ele parte
  dela e fecha, duas medições concordam: está certa e a diferença é real
  (descarrego não lançado, carga a menos, perda).
- Sem o dia seguinte não há prova: fica SUSPEITA, com o valor esperado para
  conferir com o posto. Medição repetida ou trocada entre tanques já é ERRADA.
"""
from collections import defaultdict
from datetime import timedelta
from statistics import median

from services.compensacao_vendas_service import ULTIMO_DIA_SEM_CALCULO
from services.vendas_produtos import cod_produto_das_vendas

DIAS_HISTORICO = 60
MINIMO_DIAS_HISTORICO = 10
LIMITE_MINIMO, LIMITE_MAXIMO = 200.0, 500.0
FATOR_OSCILACAO = 4
DESFAZ, PERSISTE = 0.7, 0.3   # fração da diferença que o dia seguinte devolve
CARGA_MINIMA = 1000.0         # a partir daqui a diferença pode ser um descarrego
FOLGA_DIGITO = 60.0           # litros entre o esperado e a medição com um dígito trocado
DIFERENCA_MINIMA_DIGITO = 900.0  # abaixo disso o dígito trocado casa por acaso
FOLGA_CAPACIDADE = 1.05       # o tanque comporta um pouco mais que a capacidade nominal


def _br(v):
    s = f"{float(v or 0):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return s[:-3] if s.endswith(",00") else s


def _int(v):
    return _br(round(v))


class _Dados:
    """Medições, vendas e descarregos do intervalo, por (filial, produto, dia)."""

    def __init__(self, cur, cod_empresa, filiais, ini, fim):
        p = {"emp": cod_empresa, "fil": list(filiais), "ini": ini, "fim": fim}
        cur.execute("""
            SELECT cod_filial, btrim(cod_produto) AS p, data_medicao AS dia, quantidade_medida AS medida,
                   quantidade_vendida AS venda, quantidade_descarregada AS descarga
              FROM medicoes
             WHERE cod_empresa = %(emp)s AND cod_filial = ANY(%(fil)s)
               AND data_medicao BETWEEN %(ini)s AND %(fim)s AND quantidade_medida IS NOT NULL
        """, p)
        self.medicoes = {(int(r["cod_filial"]), r["p"], r["dia"]): r for r in cur.fetchall()}

        cur.execute("""
            SELECT cod_filial, data, descricao, SUM(COALESCE(quantidade, 0)) AS q,
                   -- criado_em é UTC; a venda extra é digitada, não conta como importação
                   COALESCE(BOOL_OR((criado_em - interval '3 hours')::date > data AND NOT venda_extra), FALSE) AS subiu
              FROM vendas_diarias
             WHERE cod_empresa = %(emp)s AND cod_filial = ANY(%(fil)s) AND data BETWEEN %(ini)s AND %(fim)s
             GROUP BY 1, 2, 3
        """, p)
        self.vendas, self.com_venda = defaultdict(float), set()
        for r in cur.fetchall():
            f = int(r["cod_filial"])
            if r["subiu"]:
                self.com_venda.add((f, r["data"]))
            self.vendas[(f, cod_produto_das_vendas(r["descricao"]), r["data"])] += float(r["q"])

        # descarrego para venda extra entra no posto da venda, como em Perdas e Sobras
        cur.execute("""
            SELECT COALESCE(d.cod_filial_descarga, ve.cod_filial) AS cod_filial, btrim(d.cod_produto) AS p,
                   d.data_descarrego AS dia, SUM(d.quantidade_descarregada) AS q
              FROM descarregos_combustiveis d
              LEFT JOIN vendas_diarias ve ON ve.id = d.id_venda_extra
             WHERE d.cod_empresa = %(emp)s AND COALESCE(d.cod_filial_descarga, ve.cod_filial) = ANY(%(fil)s)
               AND d.data_descarrego BETWEEN %(ini)s AND %(fim)s
             GROUP BY 1, 2, 3
        """, p)
        self.descarregos = {(int(r["cod_filial"]), r["p"], r["dia"]): float(r["q"] or 0) for r in cur.fetchall()}

    def conta(self, filial, produto, dia):
        """A conta da medição de `dia`, ou None quando falta a medição do dia ou
        da véspera, ou quando as vendas da véspera ainda não subiram."""
        hoje = self.medicoes.get((filial, produto, dia))
        vespera = dia - timedelta(days=1)
        antes = self.medicoes.get((filial, produto, vespera))
        if not hoje or not antes or dia <= ULTIMO_DIA_SEM_CALCULO:
            return None
        if (filial, vespera) not in self.com_venda:
            return None
        venda_posto = float(hoje["venda"] or 0)
        venda = self.vendas.get((filial, produto, vespera), 0.0)
        c = {
            "medida": float(hoje["medida"]), "anterior": float(antes["medida"]),
            "venda": venda, "venda_posto": venda_posto,
            "descarrego": self.descarregos.get((filial, produto, vespera), 0.0),
            "descarrego_posto": float(hoje["descarga"] or 0),
        }
        c["esperado"] = c["anterior"] + c["descarrego"] - c["venda"]
        c["diferenca"] = c["medida"] - c["esperado"]
        return c

    def limite(self, filial, produto, dia):
        difs = []
        for n in range(1, DIAS_HISTORICO + 1):
            c = self.conta(filial, produto, dia - timedelta(days=n))
            if c:
                difs.append(abs(c["diferenca"]))
        if len(difs) < MINIMO_DIAS_HISTORICO:
            return LIMITE_MINIMO
        return min(LIMITE_MAXIMO, max(LIMITE_MINIMO, FATOR_OSCILACAO * median(difs)))


def _com_dados_do_posto(c, limite):
    """(diferença, motivo) usando a venda e/ou o descarrego informados pelo
    posto, quando são eles que fazem a conta fechar; senão, a diferença da conta."""
    dif = c["diferenca"]
    if abs(dif) <= limite:
        return dif, None
    d_venda = c["venda_posto"] - c["venda"] if c["venda_posto"] > 0 else 0.0
    d_desc = c["descarrego_posto"] - c["descarrego"]
    for venda, descarga in ((True, False), (False, True), (True, True)):
        nova = dif + (d_venda if venda else 0) - (d_desc if descarga else 0)
        mexeu = (not venda or abs(d_venda) > 1) and (not descarga or abs(d_desc) > 1)
        if mexeu and abs(nova) <= limite and abs(nova) < 0.5 * abs(dif):
            return nova, (venda, descarga)
    return dif, None


def _desfaz(a, b):
    """`b` (dia seguinte) devolve a diferença de `a`?"""
    return a * b < 0 and DESFAZ * abs(a) <= abs(b) <= abs(a) / DESFAZ


def _digito_trocado(medida, esperado):
    """A medição com um só dígito diferente que cairia no esperado, ou None."""
    texto = str(int(round(medida)))
    melhor = None
    for i, atual in enumerate(texto):
        for d in "0123456789":
            if d == atual or (i == 0 and d == "0"):
                continue
            v = int(texto[:i] + d + texto[i + 1:])
            if abs(v - esperado) <= FOLGA_DIGITO and (melhor is None or abs(v - esperado) < abs(melhor - esperado)):
                melhor = v
    return melhor


def _avaliar(dados, filial, produto, dia, limite, capacidade):
    """(situação, explicação, conta) da medição de um tanque no dia."""
    um = timedelta(days=1)
    vespera = dia - um
    hoje = dados.medicoes.get((filial, produto, dia))
    if not hoje:
        return "NAO_MEDIDA", "O posto não informou a medição deste tanque.", None
    medida = float(hoje["medida"])
    if capacidade and medida > capacidade * FOLGA_CAPACIDADE:
        return "ERRADA", f"Não cabe no tanque, que é de {_int(capacidade)} L.", dados.conta(filial, produto, dia)

    c = dados.conta(filial, produto, dia)
    if c is None:
        if (filial, produto, vespera) not in dados.medicoes:
            return "SEM_CONFERENCIA", f"Sem medição em {vespera:%d/%m} para comparar.", None
        return "SEM_CONFERENCIA", f"As vendas de {vespera:%d/%m} ainda não subiram.", None

    dif, fontes = _com_dados_do_posto(c, limite)
    if fontes:
        partes = []
        if fontes[0]:
            partes.append(f"venda (WebPostos {_br(c['venda'])} L, posto {_br(c['venda_posto'])} L)")
        if fontes[1]:
            partes.append(f"descarrego (Operações {_br(c['descarrego'])} L, posto {_br(c['descarrego_posto'])} L)")
        return "CERTA", (f"A medição fecha com o que o posto informou; confira o lançamento de "
                         f"{' e '.join(partes)} de {vespera:%d/%m}."), c
    if abs(dif) <= limite:
        return "CERTA", "", c

    def diferenca_em(d):
        x = dados.conta(filial, produto, d)
        return _com_dados_do_posto(x, limite)[0] if x else None

    antes, antes2, depois = diferenca_em(vespera), diferenca_em(dia - 2 * um), diferenca_em(dia + um)

    # A véspera é que estava errada (a menos que ela já corrigisse a anterior).
    vespera_corrigia = antes2 is not None and antes is not None and abs(antes2) > limite and _desfaz(antes2, antes)
    if antes is not None and abs(antes) > limite and _desfaz(antes, dif) and not vespera_corrigia:
        return "CERTA", (f"Corrige a de {vespera:%d/%m}, que estava errada "
                         f"({'+' if antes > 0 else ''}{_int(antes)} L naquele dia)."), c

    lado = "a mais" if dif > 0 else "a menos"
    desfez = depois is not None and _desfaz(dif, depois)
    persistiu = depois is not None and abs(depois) <= limite and abs(depois) <= PERSISTE * abs(dif)

    dicas = []
    repetida = next((d for d in (vespera, dia - 2 * um)
                     if (m := dados.medicoes.get((filial, produto, d))) and float(m["medida"]) == medida), None)
    if repetida:
        dicas.append(f"Repete exatamente a medição de {repetida:%d/%m}.")
    digito = _digito_trocado(medida, c["esperado"]) if abs(dif) >= DIFERENCA_MINIMA_DIGITO else None
    if digito and not repetida:
        dicas.append(f"Pode ter um dígito trocado: seria {_int(digito)}.")

    if desfez:
        return "ERRADA", " ".join([f"{_int(abs(dif))} L {lado}, e a medição de {dia + um:%d/%m} desfez a diferença."] + dicas), c
    if repetida and depois is None:
        return "ERRADA", f"{dicas[0]} São {_int(abs(dif))} L {lado} do que deveria.", c
    if persistiu and not repetida:
        if dif >= CARGA_MINIMA:
            causa = "Parece descarrego não lançado, ou lançado a menos."
        elif dif > 0:
            causa = "Sobra de verdade, ou descarrego lançado a menos."
        elif c["descarrego"] > 0:
            causa = "Confira o descarrego: carga recebida a menos, ou lançada a mais ou em outro dia."
        else:
            causa = "Perda de verdade, ou saída não lançada."
        return "DIFERENCA_REAL", (f"A medição de {dia + um:%d/%m} confirma esta, mas há {_int(abs(dif))} L {lado}. {causa}"), c

    texto = [f"{_int(abs(dif))} L {lado} do que deveria."] + dicas
    if depois is None:
        if dif >= CARGA_MINIMA and not digito:
            texto.append(f"Pode ser descarrego de {vespera:%d/%m} ainda não lançado.")
        texto.append(f"Confira com o posto; a medição de {dia + um:%d/%m} dirá se estava errada.")
    else:
        texto.append(f"A medição de {dia + um:%d/%m} não desfez nem confirmou a diferença.")
    return "SUSPEITA", " ".join(texto), c


def _marcar_trocadas(linhas):
    """Dois tanques do mesmo posto com as medições trocadas entre si."""
    por_filial = defaultdict(list)
    for l in linhas:
        if l["situacao"] in ("ERRADA", "SUSPEITA") and l["conta"]:
            por_filial[l["cod_filial"]].append(l)
    for lista in por_filial.values():
        for i, a in enumerate(lista):
            for b in lista[i + 1:]:
                ca, cb = a["conta"], b["conta"]
                if (abs(ca["medida"] - cb["esperado"]) <= b["limite"]
                        and abs(cb["medida"] - ca["esperado"]) <= a["limite"]):
                    for x, y in ((a, b), (b, a)):
                        x["situacao"] = "ERRADA"
                        x["explicacao"] = f"Parece trocada com a de {y['produto']}: uma está no lugar da outra."


def auditar_medicoes_do_dia(cur, cod_empresa, filiais, dia):
    """Uma linha por tanque das filiais. `cur` precisa ser RealDictCursor."""
    if not filiais:
        return []
    cur.execute("""
        SELECT f.cod_filial, f.nome_filial, btrim(ct.cod_produto) AS cod_produto,
               c.descricao AS produto, ct.capacidade_tanque AS capacidade
          FROM filiais f
          JOIN capacidade_tanques ct ON ct.cod_empresa = f.cod_empresa AND ct.cod_filial = f.cod_filial
          JOIN combustiveis c ON c.cod_empresa = ct.cod_empresa AND c.cod_produto = ct.cod_produto
         WHERE f.cod_empresa = %s AND f.ativo AND f.cod_filial = ANY(%s) AND ct.capacidade_tanque > 0
         ORDER BY f.cod_filial, ct.cod_produto
    """, (cod_empresa, list(filiais)))
    tanques = cur.fetchall()
    um = timedelta(days=1)
    dados = _Dados(cur, cod_empresa, filiais, dia - (DIAS_HISTORICO + 1) * um, dia + um)

    linhas = []
    for t in tanques:
        filial, produto = int(t["cod_filial"]), t["cod_produto"]
        limite = dados.limite(filial, produto, dia)
        situacao, explicacao, conta = _avaliar(dados, filial, produto, dia, limite, float(t["capacidade"]))
        medicao = dados.medicoes.get((filial, produto, dia))
        linhas.append({
            "cod_filial": filial, "nome_filial": t["nome_filial"], "cod_produto": produto,
            "produto": t["produto"], "limite": limite, "conta": conta,
            "medida": float(medicao["medida"]) if medicao else None,
            "situacao": situacao, "explicacao": explicacao,
            "sem_vendas": (filial, dia - um) not in dados.com_venda,
        })
    _marcar_trocadas(linhas)
    return linhas
