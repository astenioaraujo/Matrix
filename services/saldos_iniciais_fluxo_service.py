"""
Saldo inicial do Fluxo de Caixa, lido do cabeçalho do PDF analítico:

    Totais Valor (R$)
    Saldo Inicial -1.211.012,38
    Saldo -28.920,63
    Saldo Final -1.239.933,01
    Filial: BONITO I

O cabeçalho se repete em toda página e não diz se o saldo é da filial ou do
relatório inteiro. Quem decide é o movimento ("Saldo"): só é gravado o saldo
cujo movimento é o das contas da própria filial. Não há saldo por banco.
"""
import re
from decimal import Decimal

_RE_SALDO = re.compile(r"^saldo( inicial| final)?\s+(-?[\d.]+,\d{2})$")


class LeitorSaldosIniciais:
    """Acompanha a leitura do PDF, linha a linha."""

    def __init__(self):
        self._cabecalho = {}
        self._lidos = {}  # (filial, ano, mes) -> {nome no PDF: cabecalho}

    def ler_linha(self, linha_norm):
        m = _RE_SALDO.match(linha_norm)
        if not m:
            return
        chave = {" inicial": "inicial", " final": "final"}.get(m.group(1), "movimento")
        if chave == "inicial":
            self._cabecalho = {}
        self._cabecalho[chave] = Decimal(m.group(2).replace(".", "").replace(",", "."))

    def ler_filial(self, cod_filial, nome_pdf, ano, mes):
        """`cod_filial` None = filial ignorada: o cabeçalho dela é descartado."""
        cabecalho, self._cabecalho = self._cabecalho, {}
        if cod_filial and ano and mes and len(cabecalho) == 3:
            self._lidos.setdefault((cod_filial, ano, mes), {})[nome_pdf] = cabecalho

    def conferir(self, movimentos):
        """`movimentos`: {(filial, ano, mes): movimento das contas da filial}.

        Devolve (saldos confirmados, chaves sem saldo). O posto que veio com
        dois nomes tem uma seção para cada um, e os saldos se somam.
        """
        confirmados, sem_saldo = {}, []
        for chave, movimento in movimentos.items():
            secoes = self._lidos.get(chave, {}).values()
            inicial = sum((s["inicial"] for s in secoes), Decimal("0"))
            final = sum((s["final"] for s in secoes), Decimal("0"))
            lido = sum((s["movimento"] for s in secoes), Decimal("0"))
            if secoes and lido == movimento and inicial + lido == final:
                confirmados[chave] = inicial
            else:
                sem_saldo.append(chave)
        return confirmados, sem_saldo


def limpar_importados(cur, cod_empresa):
    cur.execute("DELETE FROM importacoes_saldos_iniciais WHERE cod_empresa = %s", (cod_empresa,))


def gravar_importados(cur, cod_empresa, saldos):
    for (cod_filial, ano, mes), valor in saldos.items():
        cur.execute("""
            INSERT INTO importacoes_saldos_iniciais (cod_empresa, cod_filial, ano, mes, saldo_inicial)
            VALUES (%s, %s, %s, %s, %s)
        """, (cod_empresa, cod_filial, ano, mes, valor))


def transferir(cur, cod_empresa):
    """Leva os saldos importados para a definitiva. Período que chega sem saldo
    mantém o que já tinha: o saldo inicial do mês não depende do mês."""
    cur.execute("""
        INSERT INTO lancamentos_saldos_iniciais (cod_empresa, cod_filial, ano, mes, saldo_inicial)
        SELECT cod_empresa, cod_filial, ano, mes, saldo_inicial
        FROM importacoes_saldos_iniciais
        WHERE cod_empresa = %s
        ON CONFLICT (cod_empresa, cod_filial, ano, mes)
        DO UPDATE SET saldo_inicial = EXCLUDED.saldo_inicial, atualizado_em = now()
    """, (cod_empresa,))
    total = cur.rowcount
    limpar_importados(cur, cod_empresa)
    return total
