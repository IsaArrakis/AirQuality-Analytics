import csv
from io import StringIO
from itertools import islice
from typing import Annotated, Literal

from deltalake.exceptions import DeltaError, TableNotFoundError
from fastapi import APIRouter, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from lakehouse.leitura import Tabela, VersaoInexistente, abrir, comparar, dados_da_versao, historico, linhas, resumo

router = APIRouter(prefix="/lakehouse", tags=["Lakehouse"])
Versao = Annotated[int, Query(ge=0, description="Número da versão no log Delta")]
Limite = Annotated[int, Query(ge=1, le=1000)]
Offset = Annotated[int, Query(ge=0)]
Busca = Annotated[str, Query(max_length=200, description="Texto literal em qualquer coluna")]
Poluente = Literal["co", "no2", "nox", "benzeno"]


def registrar_erros(app):
    def indisponivel(request: Request, exc: Exception):
        return JSONResponse(status_code=503, content={"detail": "Falha ao ler os dados do Lakehouse."})

    app.add_exception_handler(DeltaError, indisponivel)
    app.add_exception_handler(OSError, indisponivel)

    @app.exception_handler(TableNotFoundError)
    async def sem_tabela(request: Request, exc: Exception):
        return JSONResponse(status_code=404, content={"detail": "Tabela Delta ainda não disponível."})

    @app.exception_handler(VersaoInexistente)
    async def sem_versao(request: Request, exc: Exception):
        return JSONResponse(status_code=404, content={"detail": str(exc)})


def validar_filtro(tabela, poluente):
    if poluente and tabela != Tabela.alertas:
        raise HTTPException(422, "O filtro de poluente se aplica à tabela de alertas.")


@router.get("/tabelas", summary="Tabelas, camadas e contagens da versão atual")
def tabelas():
    return [resumo(tabela, abrir(tabela)) for tabela in Tabela]


@router.get("/tabelas/{tabela}/historico", summary="Transações Delta, da mais recente à mais antiga")
def transacoes(tabela: Tabela, limite: Limite = 100, offset: Offset = 0):
    itens = historico(abrir(tabela))
    return {"total": len(itens), "offset": offset, "limite": limite, "dados": itens[offset:offset + limite]}


@router.get("/tabelas/{tabela}/comparar", summary="Diferença entre duas versões, com contagens por poluente em alertas")
def comparar_versoes(tabela: Tabela, origem: Versao, destino: Versao):
    """Diferença = destino − origem. O percentual é nulo quando a origem tem zero registros."""
    return comparar(tabela, origem, destino)


@router.get("/tabelas/{tabela}/versoes/{versao}", summary="Consultar registros de uma versão (Time Travel)")
def registros(tabela: Tabela, versao: Annotated[int, Path(ge=0)],
              limite: Limite = 100, offset: Offset = 0, busca: Busca = "", poluente: Poluente | None = None):
    """Datas em ISO 8601. Os campos binários da Bronze são apresentados em Base64."""
    validar_filtro(tabela, poluente)
    delta = abrir(tabela, versao)
    dados = []
    total = 0
    registros = linhas(delta, busca, poluente)
    if not busca.strip() and not poluente:
        total = dados_da_versao(delta).count_rows()
        dados = list(islice(registros, offset, offset + limite)) if offset < total else []
    else:
        for linha in registros:
            if offset <= total < offset + limite:
                dados.append(linha)
            total += 1
    return {"tabela": tabela.value, "versao": versao, "total": total, "offset": offset,
            "limite": limite, "retornados": len(dados), "dados": dados}


@router.get("/tabelas/{tabela}/versoes/{versao}/csv", summary="Exportar todas as linhas da versão que atendem aos filtros",
            response_class=StreamingResponse, responses={200: {"content": {"text/csv": {}}}})
def exportar(tabela: Tabela, versao: Annotated[int, Path(ge=0)],
             busca: Busca = "", poluente: Poluente | None = None):
    validar_filtro(tabela, poluente)
    delta = abrir(tabela, versao)
    campos = dados_da_versao(delta).schema.names

    def csv_filtrado():
        buffer = StringIO()
        writer = csv.DictWriter(buffer, fieldnames=campos, delimiter=";")
        writer.writeheader()
        yield "\ufeff" + buffer.getvalue()
        for linha in linhas(delta, busca, poluente):
            buffer.seek(0)
            buffer.truncate()
            writer.writerow(linha)
            yield buffer.getvalue()

    return StreamingResponse(csv_filtrado(), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="{tabela.value}-v{versao}.csv"'})
