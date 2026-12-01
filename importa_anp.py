"""
Importação automática do CSV "Dados Cadastrais dos Revendedores Varejistas de
Combustíveis Automotivos" (ANP) para mercado_anp_importacoes /
mercado_anp_postos.

Mesma lógica de leitura e gravação da rota
routes/mercado_routes.py:importar_csv_anp (separador ';', UTF-8 com BOM ou
latin-1 como fallback, fotografia completa do país — apaga e regrava
mercado_anp_postos inteira na mesma transação). Roda fora do Flask, sem
login: chamado pelo agendamento do MyZap (scripts/importar_anp.sh), uma vez
por mês.

Uso: python3 importa_anp.py <caminho-do-csv> [nome-do-arquivo-original]
"""
import csv
import io
import re
import sys
from datetime import datetime

from db import get_connection, copiar_linhas

COLUNAS_ANP = [
    "CODIGOISIMP", "AUTORIZACAO", "DATAPUBLICACAO", "RAZAOSOCIAL", "CNPJ",
    "ENDERECO", "COMPLEMENTO", "BAIRRO", "CEP", "UF", "MUNICIPIO", "BANDEIRA",
    "DATAVINCULACAO",
]


def _texto(valor, limite=None):
    v = (valor or "").strip()
    if not v:
        return None
    return v[:limite] if limite else v


def _data_br(valor):
    v = (valor or "").strip()
    if not v:
        return None
    try:
        return datetime.strptime(v, "%d/%m/%Y").date()
    except ValueError:
        return None


def _data_do_nome(nome_arquivo):
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", nome_arquivo or "")
    if not m:
        return None
    try:
        return datetime.strptime(m.group(0), "%Y-%m-%d").date()
    except ValueError:
        return None


def ler_csv_anp(caminho):
    with open(caminho, "rb") as f:
        conteudo_bytes = f.read()
    try:
        texto = conteudo_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        texto = conteudo_bytes.decode("latin-1")

    leitor = csv.DictReader(io.StringIO(texto), delimiter=";")
    cabecalho = [(c or "").strip().upper() for c in (leitor.fieldnames or [])]

    faltando = [c for c in COLUNAS_ANP if c not in cabecalho]
    if faltando:
        raise ValueError(
            "O arquivo não tem o layout da ANP. Colunas ausentes: "
            + ", ".join(faltando)
        )

    linhas = []
    vistos = set()
    ignoradas = 0

    for reg in leitor:
        reg = {(k or "").strip().upper(): v for k, v in reg.items()}
        cnpj = re.sub(r"\D", "", (reg.get("CNPJ") or ""))

        if not cnpj or cnpj in vistos:
            ignoradas += 1
            continue
        vistos.add(cnpj)

        linhas.append((
            _texto(reg.get("CODIGOISIMP"), 20),
            _texto(reg.get("AUTORIZACAO"), 40),
            _data_br(reg.get("DATAPUBLICACAO")),
            _texto(reg.get("RAZAOSOCIAL"), 150),
            cnpj,
            _texto(reg.get("ENDERECO"), 150),
            _texto(reg.get("COMPLEMENTO"), 150),
            _texto(reg.get("BAIRRO"), 80),
            re.sub(r"\D", "", (reg.get("CEP") or "")) or None,
            (_texto(reg.get("UF"), 2) or "").upper() or None,
            _texto(reg.get("MUNICIPIO"), 80),
            _texto(reg.get("BANDEIRA"), 60),
            _data_br(reg.get("DATAVINCULACAO")),
        ))

    if not linhas:
        raise ValueError("O arquivo não tem nenhuma linha válida.")

    return linhas, ignoradas


def main():
    if len(sys.argv) < 2:
        print("uso: python3 importa_anp.py <caminho-do-csv> [nome-original]", file=sys.stderr)
        sys.exit(2)

    caminho = sys.argv[1]
    nome_arquivo = sys.argv[2] if len(sys.argv) > 2 else caminho.rsplit("/", 1)[-1]

    linhas, ignoradas = ler_csv_anp(caminho)
    data_arquivo = _data_do_nome(nome_arquivo) or datetime.now().date()

    conn = get_connection()
    try:
        cur = conn.cursor()

        cur.execute("""
            INSERT INTO mercado_anp_importacoes
                (nome_arquivo, data_arquivo, qtd_postos, id_usuario,
                 cod_empresa_origem)
            VALUES (%s, %s, %s, NULL, 'AUTOMATICO_MYZAP')
            RETURNING id_anp_importacao
        """, (nome_arquivo[:150], data_arquivo, len(linhas)))
        id_importacao = cur.fetchone()[0]

        # Fotografia completa do país: apaga tudo antes de entrar o novo
        # (mesma regra da importação manual — ver migrations/criar_tabelas_mercado_anp.sql).
        cur.execute("DELETE FROM mercado_anp_postos")
        substituidos = cur.rowcount or 0

        copiar_linhas(cur, "mercado_anp_postos", (
            "id_anp_importacao", "codigo_isimp", "autorizacao",
            "data_publicacao", "razao_social", "cnpj", "endereco",
            "complemento", "bairro", "cep", "uf", "municipio", "bandeira",
            "data_vinculacao",
        ), [(id_importacao,) + l for l in linhas])

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    print(f"Importação concluída: {len(linhas)} postos gravados "
          f"(substituíram {substituidos}; {ignoradas} ignorada(s) por CNPJ vazio/repetido).")


if __name__ == "__main__":
    main()
