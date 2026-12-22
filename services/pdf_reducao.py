"""Redução de PDF no envio (anexos de Logística → Despesas).

Nota, recibo e cupom costumam chegar como PDF escaneado pelo celular, com
página de 3–10 MB. Cada página é renderizada a DPI_PDF_REDUZIDO e regravada
como JPEG dentro de um PDF novo.

Usa o pypdfium2, que já vem instalado como dependência do pdfplumber — sem
pacote novo no requirements, e sem ghostscript (o Render nativo não deixa
instalar pacote de sistema). A página vira imagem: o texto deixa de ser
selecionável, o que para comprovante não importa.

O JPEG entra no PDF novo sem ser decodificado de volta (load_jpeg), e as
páginas são processadas uma de cada vez: a memória fica na de uma página,
não na do documento inteiro (instância de 512 MB, ver incidentes do ffmpeg
nas Aferições).

Qualquer falha, documento grande demais ou resultado que não fique menor:
sobe o original sem alteração — melhor o PDF cheio do que perdê-lo.
"""
import contextlib
import io
import os
import tempfile

DPI_PDF_REDUZIDO = 130
QUALIDADE_PDF_REDUZIDO = 70
MAX_PAGINAS_REDUCAO = 40
# Foto salva como PDF vem com página enorme (3000 pontos): a 130 dpi a imagem
# cresceria em vez de encolher. A4 a 130 dpi tem 1520 px e não é afetada.
LADO_MAXIMO_PAGINA = 1600


def _reduzir(caminho_entrada, caminho_saida):
    import pypdfium2 as pdfium

    origem = pdfium.PdfDocument(caminho_entrada)
    novo = pdfium.PdfDocument.new()
    buffers = []
    try:
        if len(origem) == 0 or len(origem) > MAX_PAGINAS_REDUCAO:
            return False
        escala = DPI_PDF_REDUZIDO / 72
        for indice in range(len(origem)):
            pagina = origem[indice]
            largura, altura = pagina.get_size()
            bitmap = pagina.render(scale=min(escala, LADO_MAXIMO_PAGINA / max(largura, altura)))
            imagem = bitmap.to_pil().convert("RGB")
            bitmap.close()
            pagina.close()

            jpeg = io.BytesIO()
            imagem.save(jpeg, "JPEG", quality=QUALIDADE_PDF_REDUZIDO, optimize=True)
            imagem.close()
            jpeg.seek(0)
            buffers.append(jpeg)

            nova = novo.new_page(largura, altura)
            objeto = pdfium.PdfImage.new(novo)
            objeto.load_jpeg(jpeg, inline=False, autoclose=False)
            objeto.set_matrix(pdfium.PdfMatrix().scale(largura, altura))
            nova.insert_obj(objeto)
            nova.gen_content()
            nova.close()

        novo.save(caminho_saida)
        return True
    finally:
        novo.close()
        origem.close()
        for b in buffers:
            b.close()


@contextlib.contextmanager
def preparar_pdf_reduzido(file_obj, nome_original, reduzir=True):
    """Entrega (caminho_final, tamanho_final, tamanho_original, reduzido) e
    apaga os temporários ao sair."""
    fd_entrada, caminho_entrada = tempfile.mkstemp(suffix=".pdf")
    os.close(fd_entrada)
    fd_saida, caminho_saida = tempfile.mkstemp(suffix=".pdf")
    os.close(fd_saida)

    try:
        file_obj.save(caminho_entrada)
        tamanho_original = os.path.getsize(caminho_entrada)

        reduzido = False
        if reduzir:
            try:
                reduzido = (
                    _reduzir(caminho_entrada, caminho_saida)
                    and 0 < os.path.getsize(caminho_saida) < tamanho_original
                )
            except Exception:
                reduzido = False

        caminho_final = caminho_saida if reduzido else caminho_entrada
        yield caminho_final, os.path.getsize(caminho_final), tamanho_original, reduzido
    finally:
        for caminho in (caminho_entrada, caminho_saida):
            try:
                os.remove(caminho)
            except OSError:
                pass
