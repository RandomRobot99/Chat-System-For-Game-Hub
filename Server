import asyncio
import json
import os

import websockets

clients = {}  # websocket -> username


async def broadcast(data):
    message = json.dumps(data)
    if clients:
        await asyncio.gather(
            *(ws.send(message) for ws in list(clients)),
            return_exceptions=True,
        )


async def handler(ws):
    username = None
    try:
        async for raw in ws:
            try:
                data = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(data, dict):
                continue

            action = data.get("action")
            if action == "join" and username is None:
                name = data.get("username")
                if not isinstance(name, str) or not 1 <= len(name.strip()) <= 24:
                    await ws.send(json.dumps({"type": "error", "error": "Username must be 1-24 characters."}))
                    continue
                name = name.strip()
                if name in clients.values():
                    await ws.send(json.dumps({"type": "error", "error": "That name is already in use."}))
                    continue
                username = name
                clients[ws] = username
                await ws.send(json.dumps({"type": "joined", "username": username}))
                await broadcast({"type": "system", "message": f"{username} joined the chat."})

            elif action == "message" and username is not None:
                message = data.get("message")
                if isinstance(message, str) and 1 <= len(message.strip()) <= 280:
                    await broadcast({"type": "message", "username": username, "message": message.strip()})
    finally:
        if ws in clients:
            name = clients.pop(ws)
            await broadcast({"type": "system", "message": f"{name} left the chat."})


async def main():
    # Hosts like Render set the PORT environment variable.
    port = int(os.environ.get("PORT", 8080))
    async with websockets.serve(handler, "0.0.0.0", port):
        print(f"Chat relay running on port {port}")
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
