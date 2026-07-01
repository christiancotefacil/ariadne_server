import asyncio
import json
import uuid
from itertools import cycle
from typing import Dict

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Header, HTTPException
from pydantic import BaseModel

app = FastAPI()

API_TOKEN = "pkuNTrqki44j4VchD9i0IvXR2hNyMRb3"
CLIENT_TOKEN = "0UsCfOnv5oQcfRfNTb71H2k5N6BKPLp7"

clients: Dict[str, WebSocket] = {}
pending_jobs: Dict[str, asyncio.Future] = {}


class ProxyRequest(BaseModel):
    method: str = "GET"
    headers: dict = {}
    body: str | None = None


def validate_url(url: str):
    from urllib.parse import urlparse

    parsed = urlparse(url)

    if parsed.scheme not in ("http", "https"):
        raise HTTPException(400, "URL inválida")


@app.websocket("/ws/client/{client_id}")
async def websocket_client(
    websocket: WebSocket,
    client_id: str,
    token: str | None = None,
):
    if token != CLIENT_TOKEN:
        await websocket.close(code=1008)
        return

    await websocket.accept()
    clients[client_id] = websocket

    try:
        while True:
            message = await websocket.receive_text()
            data = json.loads(message)

            job_id = data.get("job_id")
            if job_id in pending_jobs:
                pending_jobs[job_id].set_result(data)

    except WebSocketDisconnect:
        clients.pop(client_id, None)


@app.post("/solve")
async def solve(
    request: ProxyRequest,
    x_nc_url: str = Header(...),
    authorization: str | None = Header(None),
):
    if authorization != f"Bearer {API_TOKEN}":
        raise HTTPException(401, "Não autorizado")

    validate_url(x_nc_url)

    if not clients:
        raise HTTPException(503, "Nenhum client conectado")

    client_cycle = cycle(clients.items())

    client_id, websocket = next(client_cycle)

    job_id = str(uuid.uuid4())
    future = asyncio.get_event_loop().create_future()
    pending_jobs[job_id] = future

    payload = {
        "job_id": job_id,
        "url": x_nc_url,
        "method": request.method,
        "headers": request.headers,
        "body": request.body,
    }

    await websocket.send_text(json.dumps(payload))

    try:
        response = await asyncio.wait_for(future, timeout=60)
        return response

    except asyncio.TimeoutError:
        raise HTTPException(504, "Timeout aguardando client")

    finally:
        pending_jobs.pop(job_id, None)


@app.get("/clients")
async def list_clients():
    return {
        "online": list(clients.keys()),
        "total": len(clients),
    }
