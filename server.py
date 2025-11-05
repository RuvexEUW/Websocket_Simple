import asyncio
import json
import websockets
from websockets.exceptions import ConnectionClosed

clients_ws = {}

async def send_all(message: dict):
    if not clients_ws:
        return
    data = json.dumps(message)
    dead = []
    for ws in list(clients_ws.keys()):
        try:
            await ws.send(data)
        except ConnectionClosed:
            dead.append(ws)
    for ws in dead:
        clients_ws.pop(ws, None)

async def handler(ws):
    # 1) Registrierung erwarten
    try:
        reg_raw = await ws.recv()
    except ConnectionClosed:
        return
    try:
        reg = json.loads(reg_raw)
    except json.JSONDecodeError:
        await ws.close(code=1003, reason="Expected JSON")
        return
    username = reg.get("username")
    if not username:
        await ws.close(code=1003, reason="First message must be register with username")
        return

    clients_ws[ws] = username
    print(f"[+] {username} connected")
    await ws.send(json.dumps({"type": "registered", "username": username}))

    # 2) Nachrichtenloop
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            if msg.get("type") == "chat":
                # Nachricht erzeugen und an alle senden (inkl. Sender)
                payload = {
                    "type": "chat",
                    "from": username,
                    "text": msg.get("text", ""),
                    "ts": msg.get("ts") or asyncio.get_event_loop().time()
                }
                await send_all(payload)

            elif msg.get("type") == "ping":
                await ws.send(json.dumps({"type": "pong"}))

    except ConnectionClosed:
        pass
    finally:
        print(f"[-] {username} disconnected")
        clients_ws.pop(ws, None)

async def main():
    print("Chat-Server: ws://localhost:9001")
    async with websockets.serve(handler, "localhost", 9001, ping_interval=20, ping_timeout=20):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())