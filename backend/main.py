"""Ponto de entrada FastAPI para o backend de conciliação."""

from __future__ import annotations

import io
import sys
from datetime import date
from pathlib import Path
from typing import List, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from backend.service import ReconciliacaoService

app = FastAPI(title="ZVC Conciliação API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(GZipMiddleware, minimum_size=512)

_service: ReconciliacaoService | None = None
_service_error: Exception | None = None

try:
    _service = ReconciliacaoService()
except Exception as exc:  # pragma: no cover - inicialização crítica
    _service_error = exc


def _get_service() -> ReconciliacaoService:
    if _service is None:
        raise HTTPException(status_code=500, detail=f"Falha ao iniciar serviço: {_service_error}")
    return _service


class ChatMessage(BaseModel):
    role: str = Field(..., description="Role da mensagem (user ou assistant).")
    content: str = Field(..., description="Conteúdo em texto.")


class ChatRequest(BaseModel):
    inicio: date
    fim: date
    question: str = Field(..., min_length=1, description="Pergunta do usuário.")
    history: List[ChatMessage] = Field(default_factory=list)


@app.get("/health")
def health() -> dict:
    service = _get_service()
    return {
        "status": "ok",
        "fonte_dados": "Databricks SQL",
        "use_databricks": True,
        "has_azure": service.has_azure,
        "bounds": {
            "min": service.bounds_min.isoformat() if service.bounds_min else None,
            "max": service.bounds_max.isoformat() if service.bounds_max else None,
        },
    }


@app.get("/api/period/default")
def default_period() -> dict:
    service = _get_service()
    inicio, fim = service.default_period()
    return {
        "inicio": inicio.isoformat(),
        "fim": fim.isoformat(),
        "min_date": service.bounds_min.isoformat() if service.bounds_min else None,
        "max_date": service.bounds_max.isoformat() if service.bounds_max else None,
        "fonte_dados": "Databricks SQL",
        "use_databricks": True,
        "has_azure": service.has_azure,
    }


@app.get("/api/period/summary")
def period_summary(
    inicio: Optional[date] = Query(None, description="Data inicial no formato YYYY-MM-DD."),
    fim: Optional[date] = Query(None, description="Data final no formato YYYY-MM-DD."),
) -> dict:
    service = _get_service()
    try:
        if inicio is None or fim is None:
            default_inicio, default_fim = service.default_period()
            inicio = inicio or default_inicio
            fim = fim or default_fim
        return service.period_summary(inicio, fim)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/clientes/{cliente}/diferencas")
def cliente_diferencas(
    cliente: str,
    inicio: date = Query(..., description="Data inicial no formato YYYY-MM-DD."),
    fim: date = Query(..., description="Data final no formato YYYY-MM-DD."),
) -> dict:
    service = _get_service()
    return service.cliente_diferencas(inicio, fim, cliente)


@app.get("/api/clientes/{cliente}/detalhes")
def cliente_detalhes(
    cliente: str,
    atribuicao: str = Query(..., min_length=1, description="Identificador da atribuição."),
    inicio: date = Query(..., description="Data inicial no formato YYYY-MM-DD."),
    fim: date = Query(..., description="Data final no formato YYYY-MM-DD."),
) -> dict:
    service = _get_service()
    try:
        return service.detalhes_atribuicao(cliente, atribuicao, inicio, fim)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/period/export/{tabela}")
def export_period(
    tabela: str,
    inicio: date = Query(..., description="Data inicial no formato YYYY-MM-DD."),
    fim: date = Query(..., description="Data final no formato YYYY-MM-DD."),
) -> StreamingResponse:
    service = _get_service()
    try:
        csv_bytes, filename = service.period_export(inicio, fim, tabela)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    stream = io.BytesIO(csv_bytes)
    headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
    return StreamingResponse(stream, media_type="text/csv", headers=headers)


@app.get("/api/detalhes/export")
def export_period_detalhes(
    inicio: date = Query(..., description="Data inicial no formato YYYY-MM-DD."),
    fim: date = Query(..., description="Data final no formato YYYY-MM-DD."),
) -> StreamingResponse:
    service = _get_service()
    zip_bytes, filename = service.period_detalhes_export(inicio, fim)
    stream = io.BytesIO(zip_bytes)
    headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
    return StreamingResponse(stream, media_type="application/zip", headers=headers)


@app.get("/api/clientes/{cliente}/export")
def export_cliente(
    cliente: str,
    inicio: date = Query(..., description="Data inicial no formato YYYY-MM-DD."),
    fim: date = Query(..., description="Data final no formato YYYY-MM-DD."),
) -> StreamingResponse:
    service = _get_service()
    csv_bytes, filename = service.cliente_export(inicio, fim, cliente)
    stream = io.BytesIO(csv_bytes)
    headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
    return StreamingResponse(stream, media_type="text/csv", headers=headers)


@app.get("/api/clientes/{cliente}/detalhes/{view}/export")
def export_detalhes(
    cliente: str,
    view: str,
    atribuicao: str = Query(..., min_length=1, description="Identificador da atribuição."),
    inicio: date = Query(..., description="Data inicial no formato YYYY-MM-DD."),
    fim: date = Query(..., description="Data final no formato YYYY-MM-DD."),
) -> StreamingResponse:
    service = _get_service()
    view_normalized = view.strip().upper()
    if view_normalized not in {"A", "B"}:
        raise HTTPException(status_code=400, detail="View deve ser 'A' ou 'B'.")
    csv_bytes, filename = service.detalhes_export(inicio, fim, cliente, atribuicao, view_normalized)
    stream = io.BytesIO(csv_bytes)
    headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
    return StreamingResponse(stream, media_type="text/csv", headers=headers)


@app.post("/api/chat")
async def chat(request: ChatRequest = Body(...)) -> dict:
    service = _get_service()
    if not service.has_azure:
        raise HTTPException(status_code=503, detail="Azure OpenAI não configurado.")
    try:
        response = await service.chat(
            request.inicio,
            request.fim,
            [message.dict() for message in request.history],
            request.question,
        )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    return {"response": response}


@app.get("/")
def root() -> dict:
    """Endpoint informativo básico."""
    return {
        "name": "ZVC Conciliação API",
        "docs": "/docs",
        "health": "/health",
    }
