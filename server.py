import asyncio
import json
import websockets
import redis.asyncio as redis
from websockets.server import WebSocketServerProtocol

#https://media.w3.org/2010/05/sintel/trailer.mp4
#https://loremfile.dev/mp4/720p-5s.mp4
#https://www.w3schools.com/html/mov_bbb.mp4

# --- Конфигурация ---
REDIS_URL = "redis://localhost:6379/0"
HOST = "localhost"
PORT = 8765

rooms: dict[str, set[WebSocketServerProtocol]] = {}
rooms_lock = asyncio.Lock()

redis_client = redis.from_url(REDIS_URL, decode_responses=True)


async def get_room_state(room_id: str) -> dict:
    key = f"room:{room_id}:state"
    data = await redis_client.hgetall(key)
    if not data:
        return {"position": 0.0, "is_playing": False, "source": ""}
    return {
        "position": float(data.get("position", 0)),
        "is_playing": data.get("is_playing") == "1",
        "source": data.get("source", "")
    }


async def save_room_state(room_id: str, position: float, is_playing: bool, source: str | None = None):
    key = f"room:{room_id}:state"
    mapping = {
        "position": position,
        "is_playing": "1" if is_playing else "0",
    }
    if source is not None:
        mapping["source"] = source
    await redis_client.hset(key, mapping=mapping)
    await redis_client.expire(key, 7200)


async def redis_listener(room_id: str):
    pubsub = redis_client.pubsub()
    channel = f"room:{room_id}:sync"
    await pubsub.subscribe(channel)
    print(f"[Redis] Подписка на канал: {channel}")

    async for message in pubsub.listen():
        if message["type"] != "message":
            continue
        try:
            payload = json.loads(message["data"])
            async with rooms_lock:
                clients = rooms.get(room_id, set()).copy()
            if not clients:
                continue
            disconnected = set()
            for ws in clients:
                try:
                    await ws.send(json.dumps(payload))
                except websockets.exceptions.ConnectionClosed:
                    disconnected.add(ws)
                except Exception as e:
                    print(f"[Broadcast Error] {e}")
                    disconnected.add(ws)
            if disconnected:
                async with rooms_lock:
                    rooms[room_id] -= disconnected
        except json.JSONDecodeError:
            print(f"[Redis] Ошибка парсинга JSON: {message['data']}")
        except Exception as e:
            print(f"[Redis Listener Error] {e}")


async def handle_client(websocket: WebSocketServerProtocol):
    path = websocket.path if hasattr(websocket, "path") else "/"
    room_id = path.strip("/").split("/")[0] or "default"

    print(f"[WS] Клиент подключился к комнате: {room_id}")

    async with rooms_lock:
        if room_id not in rooms:
            rooms[room_id] = set()
            asyncio.create_task(redis_listener(room_id))
        rooms[room_id].add(websocket)

    state = await get_room_state(room_id)
    await websocket.send(json.dumps({
        "type": "init",
        "data": state
    }))

    try:
        async for raw_message in websocket:
            try:
                msg = json.loads(raw_message)
                event_type = msg.get("type")
                data = msg.get("data", {})

                if event_type in ("play", "pause", "seek", "source"):
                    position = float(data.get("position", 0))

                    if event_type == "play":
                        await save_room_state(room_id, position, True)
                    elif event_type == "pause":
                        await save_room_state(room_id, position, False)
                    elif event_type == "seek":
                        # сохраняем позицию, флаг is_playing не меняем
                        current = await get_room_state(room_id)
                        await save_room_state(room_id, position, current["is_playing"])
                    elif event_type == "source":
                        source = data.get("source", "")
                        current = await get_room_state(room_id)
                        await save_room_state(room_id, 0.0, False, source)
                        position = 0.0
                        data["source"] = source

                    channel = f"room:{room_id}:sync"
                    payload = {
                        "type": event_type,
                        "data": data,
                        "sender": id(websocket)
                    }
                    await redis_client.publish(channel, json.dumps(payload))

            except json.JSONDecodeError:
                print(f"[WS] Неверный JSON от клиента: {raw_message}")
            except Exception as e:
                print(f"[WS Error] {e}")

    except websockets.exceptions.ConnectionClosed:
        print(f"[WS] Клиент отключился от комнаты: {room_id}")
    finally:
        async with rooms_lock:
            if room_id in rooms:
                rooms[room_id].discard(websocket)


async def main():
    print(f"Сервер запущен: ws://{HOST}:{PORT}")
    print("Подключение: ws://localhost:8765/название_комнаты")
    async with websockets.serve(handle_client, HOST, PORT):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())