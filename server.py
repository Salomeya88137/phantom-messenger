"""
PHANTOM Messenger — WebSocket Server
Запуск локально: uvicorn server:app --host 0.0.0.0 --port 8000
"""

import json
import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from typing import Dict, List
import time

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# rooms[room_code] = list of WebSocket connections with metadata
rooms: Dict[str, List[dict]] = {}


async def broadcast(room_code: str, message: dict, exclude_ws: WebSocket = None):
    """Отправить сообщение всем в комнате."""
    if room_code not in rooms:
        return
    dead = []
    for peer in rooms[room_code]:
        if peer["ws"] is exclude_ws:
            continue
        try:
            await peer["ws"].send_text(json.dumps(message))
        except Exception:
            dead.append(peer)
    for d in dead:
        rooms[room_code].remove(d)


@app.websocket("/ws/{room_code}/{username}")
async def websocket_endpoint(ws: WebSocket, room_code: str, username: str):
    await ws.accept()

    # Инициализируем комнату
    if room_code not in rooms:
        rooms[room_code] = []

    peer = {"ws": ws, "username": username, "joined": time.time()}
    rooms[room_code].append(peer)

    # Уведомляем остальных
    await broadcast(room_code, {
        "type": "system",
        "text": f"{username} присоединился к комнате",
        "users": [p["username"] for p in rooms[room_code]]
    }, exclude_ws=ws)

    # Отправляем новому участнику список текущих участников
    await ws.send_text(json.dumps({
        "type": "welcome",
        "users": [p["username"] for p in rooms[room_code] if p["ws"] is not ws]
    }))

    try:
        while True:
            raw = await ws.receive_text()
            data = json.loads(raw)
            data["sender"] = username
            data["time"] = time.strftime("%H:%M")

            # Пересылаем всем остальным в комнате
            await broadcast(room_code, data, exclude_ws=ws)

    except WebSocketDisconnect:
        rooms[room_code] = [p for p in rooms[room_code] if p["ws"] is not ws]
        await broadcast(room_code, {
            "type": "system",
            "text": f"{username} покинул комнату",
            "users": [p["username"] for p in rooms[room_code]]
        })
        if not rooms[room_code]:
            del rooms[room_code]


@app.get("/")
def root():
    return {"status": "PHANTOM server running", "rooms": len(rooms)}
