from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Query
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel
import asyncio
import sqlite3
import json
import os
from typing import Dict, List
from datetime import datetime

app = FastAPI(title="Брейнрайтинг 6-3-5")

# ============================================================
# In-memory storage (для MVP — быстрее и надёжнее SQLite)
# ============================================================
rooms: Dict[str, dict] = {}
room_connections: Dict[str, List[WebSocket]] = {}
room_tasks: Dict[str, asyncio.Task] = {}

TOTAL_ROUNDS = 3


# ============================================================
# SQLite — только для финального сохранения результатов
# ============================================================
def init_db():
    conn = sqlite3.connect('results.db')
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS sessions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            room_id TEXT NOT NULL,
            question TEXT NOT NULL,
            created_at TEXT NOT NULL,
            finished_at TEXT,
            participants TEXT,
            ideas TEXT,
            shift_direction TEXT
        )
    ''')
    conn.commit()
    conn.close()


def save_session_to_db(room_id: str, room_data: dict):
    conn = sqlite3.connect('results.db')
    cursor = conn.cursor()
    cursor.execute('''
        INSERT INTO sessions (room_id, question, created_at, finished_at, participants, ideas, shift_direction)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    ''', (
        room_id,
        room_data['question'],
        room_data.get('created_at', datetime.now().isoformat()),
        datetime.now().isoformat(),
        json.dumps(room_data['participants'], ensure_ascii=False),
        json.dumps(room_data['tables'], ensure_ascii=False),
        room_data['shift_direction']
    ))
    conn.commit()
    conn.close()


# ============================================================
# Pydantic-модели
# ============================================================
class RoomCreate(BaseModel):
    room_id: str
    question: str
    round_duration: int = 120
    shift_direction: str = "right"


class JoinRoom(BaseModel):
    room_id: str
    name: str


class IdeaSubmit(BaseModel):
    idea: str


# ============================================================
# Фоновая задача: таймер раундов и ротация таблиц
# ============================================================
async def room_timer_task(room_id: str):
    """
    Фоновая asyncio-задача для каждой комнаты.
    Каждую секунду уменьшает time_remaining.
    По истечении — сдвигает таблицы и переходит к следующему раунду.
    После 3-го раунда — сохраняет в SQLite и рассылает финальное состояние.
    """
    try:
        while room_id in rooms:
            room = rooms[room_id]

            if room['status'] != 'playing':
                await asyncio.sleep(0.5)
                continue

            if room['time_remaining'] > 0:
                room['time_remaining'] -= 1
                await broadcast_room_state(room_id)
                await asyncio.sleep(1)
            else:
                # Раунд завершён
                if room['current_round'] < TOTAL_ROUNDS:
                    # Сдвигаем таблицы между участниками
                    shift_tables(room_id)
                    room['current_round'] += 1
                    room['time_remaining'] = room['round_duration']
                    await broadcast_room_state(room_id)
                else:
                    # Все раунды завершены
                    room['status'] = 'finished'
                    save_session_to_db(room_id, room)
                    await broadcast_room_state(room_id)
                    break

    except asyncio.CancelledError:
        pass
    except Exception as e:
        print(f"[ERROR] Timer task for room '{room_id}': {e}")


def shift_tables(room_id: str):
    """
    Ротирует таблицы идей между участниками.
    right = по часовой (последняя таблица → первому)
    left  = против часовой (первая таблица → последнему)
    """
    room = rooms[room_id]
    tables = room['tables']
    direction = room['shift_direction']

    if len(tables) < 2:
        return

    if direction == 'right':
        room['tables'] = [tables[-1]] + tables[:-1]
    else:
        room['tables'] = tables[1:] + [tables[0]]


async def broadcast_room_state(room_id: str):
    """Рассылает JSON-состояние комнаты всем подключённым WebSocket-клиентам."""
    if room_id not in room_connections:
        return

    room = rooms.get(room_id)
    if not room:
        return

    message = {
        'type': 'room_state',
        'data': {
            'room_id': room['room_id'],
            'question': room['question'],
            'round_duration': room['round_duration'],
            'shift_direction': room['shift_direction'],
            'status': room['status'],
            'participants': room['participants'],
            'current_round': room['current_round'],
            'time_remaining': room['time_remaining'],
            'tables': room['tables'],
            'created_at': room['created_at']
        }
    }

    disconnected = []
    for websocket in room_connections[room_id]:
        try:
            await websocket.send_json(message)
        except Exception:
            disconnected.append(websocket)

    for ws in disconnected:
        if ws in room_connections[room_id]:
            room_connections[room_id].remove(ws)


# ============================================================
# Startup
# ============================================================
@app.on_event("startup")
async def startup_event():
    init_db()


# ============================================================
# Раздача интерфейса
# ============================================================
@app.get("/", response_class=HTMLResponse)
async def get_index():
    # Сначала пробуем собранный dist/index.html, затем корневой
    dist_path = os.path.join('dist', 'index.html')
    if os.path.exists(dist_path):
        return FileResponse(dist_path, media_type='text/html')
    
    root_path = 'index.html'
    if os.path.exists(root_path):
        return FileResponse(root_path, media_type='text/html')
    
    return HTMLResponse("<h1>index.html not found</h1>", status_code=404)


# ============================================================
# API: Управление комнатами
# ============================================================
@app.post("/api/rooms")
async def create_room(room: RoomCreate):
    if room.room_id in rooms:
        raise HTTPException(status_code=400, detail="Комната с таким кодом уже существует")

    rooms[room.room_id] = {
        'room_id': room.room_id,
        'question': room.question,
        'round_duration': room.round_duration,
        'shift_direction': room.shift_direction,
        'status': 'lobby',
        'participants': [],
        'current_round': 1,
        'time_remaining': room.round_duration,
        'tables': [],
        'created_at': datetime.now().isoformat()
    }
    room_connections[room.room_id] = []

    return {"status": "created", "room_id": room.room_id}


@app.post("/api/rooms/{room_id}/join")
async def join_room(room_id: str, join_data: JoinRoom):
    if room_id not in rooms:
        raise HTTPException(status_code=404, detail="Комната не найдена")

    room = rooms[room_id]

    if join_data.name not in room['participants']:
        room['participants'].append(join_data.name)
        room['tables'].append([])

    return {
        "status": "joined",
        "room_id": room_id,
        "participant_index": room['participants'].index(join_data.name)
    }


@app.post("/api/rooms/{room_id}/start")
async def start_room(room_id: str):
    if room_id not in rooms:
        raise HTTPException(status_code=404, detail="Комната не найдена")

    room = rooms[room_id]

    if len(room['participants']) < 2:
        raise HTTPException(status_code=400, detail="Нужно минимум 2 участника для старта")

    room['status'] = 'playing'
    room['current_round'] = 1
    room['time_remaining'] = room['round_duration']

    # Запускаем фоновую задачу таймера
    if room_id in room_tasks:
        room_tasks[room_id].cancel()

    task = asyncio.create_task(room_timer_task(room_id))
    room_tasks[room_id] = task

    await broadcast_room_state(room_id)
    return {"status": "started"}


@app.post("/api/rooms/{room_id}/idea")
async def submit_idea(room_id: str, idea: IdeaSubmit, participant_index: int = Query(...)):
    if room_id not in rooms:
        raise HTTPException(status_code=404, detail="Комната не найдена")

    room = rooms[room_id]

    if room['status'] != 'playing':
        raise HTTPException(status_code=400, detail="Сессия не активна")

    if participant_index < 0 or participant_index >= len(room['tables']):
        raise HTTPException(status_code=400, detail="Неверный индекс участника")

    # Ограничение: максимум 3 идеи на раунд (9 за сессию)
    max_ideas = room['current_round'] * 3
    if len(room['tables'][participant_index]) >= max_ideas:
        raise HTTPException(status_code=400, detail="Лимит идей для текущего раунда исчерпан")

    room['tables'][participant_index].append(idea.idea)
    await broadcast_room_state(room_id)

    return {"status": "idea_added", "total_ideas": len(room['tables'][participant_index])}


@app.get("/api/rooms/{room_id}/state")
async def get_room_state(room_id: str):
    """REST-эндпоинт для получения состояния (фоллбэк если WS недоступен)."""
    if room_id not in rooms:
        raise HTTPException(status_code=404, detail="Комната не найдена")
    return rooms[room_id]


# ============================================================
# WebSocket
# ============================================================
@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str):
    await websocket.accept()

    if room_id not in room_connections:
        room_connections[room_id] = []

    room_connections[room_id].append(websocket)

    try:
        # Сразу отправляем текущее состояние
        if room_id in rooms:
            await websocket.send_json({
                'type': 'room_state',
                'data': rooms[room_id]
            })

        # Держим соединение открытым
        while True:
            await websocket.receive_text()

    except WebSocketDisconnect:
        pass
    except Exception as e:
        print(f"[WS ERROR] {e}")
    finally:
        if room_id in room_connections and websocket in room_connections[room_id]:
            room_connections[room_id].remove(websocket)


# ============================================================
# Entry point
# ============================================================
if __name__ == "__main__":
    import uvicorn
    print("🧠 Брейнрайтинг 6-3-5 — сервер запущен")
    print("   http://localhost:8000")
    uvicorn.run(app, host="0.0.0.0", port=8000)
