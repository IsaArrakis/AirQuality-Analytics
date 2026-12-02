from datetime import date, datetime, time
from typing import Literal
import os
import math

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pymongo import MongoClient, ASCENDING
from pymongo.errors import PyMongoError
from consultas_delta import router, registrar_erros

app = FastAPI(title="AirQuality Analytics API", version="1.0.0",
              description="Consulta de dados ambientais históricos. Alertas estatísticos, não regulatórios.")
app.include_router(router)
registrar_erros(app)
client = MongoClient(os.getenv("MONGO_URI", "mongodb://airquality-mongodb:27017/"),
                     serverSelectionTimeoutMS=3000, socketTimeoutMS=5000)
db = client["airquality"]

@app.exception_handler(PyMongoError)
async def mongo_error(request: Request, exc: PyMongoError):
    return JSONResponse(status_code=503, content={"detail": "Banco de dados indisponível."})


def clean(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {k: clean(v) for k, v in value.items()}
    if isinstance(value, list):
        return [clean(v) for v in value]
    return value


def periodo(campo, inicio, fim):
    if inicio and fim and inicio > fim:
        raise HTTPException(422, "A data inicial deve ser anterior ou igual à final.")
    cond = {}
    if inicio:
        cond["$gte"] = datetime.combine(inicio, time.min)
    if fim:
        cond["$lte"] = datetime.combine(fim, time.max)
    return {campo: cond} if cond else {}


def listar(colecao, filtro, campo, limite, offset):
    total = colecao.count_documents(filtro)
    cursor = colecao.find(filtro, {"_id": 0}).sort([(campo, ASCENDING), ("_id", ASCENDING)]).skip(offset).limit(limite)
    itens = clean(list(cursor))
    return {"total": total, "retornados": len(itens), "offset": offset, "limite": limite, "dados": itens}


@app.get("/health", tags=["Sistema"])
def health():
    client.admin.command("ping")
    return {"status": "ok", "mongodb": "conectado"}


@app.get("/indicadores", tags=["Dados ambientais"])
def indicadores(inicio: date | None = None, fim: date | None = None,
                limite: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    return listar(db.indicadores, periodo("dia", inicio, fim), "dia", limite, offset)


@app.get("/alertas", tags=["Dados ambientais"])
def alertas(inicio: date | None = None, fim: date | None = None,
            poluente: Literal["co", "no2", "nox", "benzeno"] | None = None,
            limite: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    filtro = periodo("timestamp", inicio, fim)
    if poluente:
        filtro["poluente"] = poluente
    return listar(db.alertas, filtro, "timestamp", limite, offset)


@app.get("/qualidade", tags=["Dados ambientais"])
def qualidade():
    documento = db.qualidade.find_one({}, {"_id": 0})
    if documento is None:
        raise HTTPException(404, "Relatório de qualidade não encontrado.")
    return clean(documento)


@app.get("/resumo", tags=["Dados ambientais"])
def resumo():
    registros = list(db.indicadores.aggregate([{"$group": {
        "_id": None, "dias_analisados": {"$sum": 1},
        "medicoes": {"$sum": "$total_medicoes"},
        "temperatura_media_diaria": {"$avg": "$temperatura_media"},
        "umidade_media_diaria": {"$avg": "$umidade_media"},
        "inicio": {"$min": "$dia"}, "fim": {"$max": "$dia"}
    }}]))
    resultado = registros[0] if registros else {"dias_analisados": 0, "medicoes": 0,
        "temperatura_media_diaria": None, "umidade_media_diaria": None, "inicio": None, "fim": None}
    resultado.pop("_id", None)
    resultado["alertas"] = db.alertas.count_documents({})
    return clean(resultado)
